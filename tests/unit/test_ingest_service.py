"""IngestService control flow with in-memory fakes. The page transaction itself
(locks, versions, counts) is tested against Postgres in
tests/integration/test_sync_repository.py."""

import dataclasses
import json
import logging
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from trialradar.clients.ports import (
    FinishedRun,
    InvalidPageToken,
    KeepRule,
    PageTask,
    RunKind,
    SavePageResult,
    SyncAlreadyRunning,
    SyncRun,
    TrialPage,
    TrialQuery,
    TrialSourceError,
    TrialSourceUnavailable,
)
from trialradar.domain.versioning import TrialSnapshot
from trialradar.ingest.service import (
    IngestLimits,
    IngestService,
    PageOutcome,
    daily_query,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
NOW = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)
LIMITS = IngestLimits(
    stale_after=timedelta(hours=2),
    resend_after=timedelta(minutes=5),
    topic_max_studies=25_000,
    max_pages={"first_load": 60, "daily": 60},
)
RA = "D001172"


def study(nct_id: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((FIXTURES / f"{nct_id}.json").read_text())
    return loaded


A = study("NCT01711359")
B = study("NCT00650767")


class FakeSource:
    def __init__(self, *results: TrialPage | Exception) -> None:
        self.results = list(results)
        self.calls: list[tuple[TrialQuery, str | None]] = []

    async def fetch_page(self, query: TrialQuery, page_token: str | None) -> TrialPage:
        self.calls.append((query, page_token))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    async def fetch_catalog_page(self, page_token: str | None) -> TrialPage:
        raise AssertionError("not used")


class FakeQueue:
    def __init__(self) -> None:
        self.sent: list[PageTask] = []

    async def send_page(self, task: PageTask) -> None:
        self.sent.append(task)


class FakeRepository:
    """Keeps the repository's contract in memory: one running run per slot,
    pages applied only at the checkpoint, the last page finishes the run."""

    def __init__(self) -> None:
        self.runs: dict[uuid.UUID, SyncRun] = {}
        self.saved: list[tuple[int, list[TrialSnapshot], KeepRule]] = []
        self.seen: dict[uuid.UUID, set[str]] = {}
        self.errors: dict[uuid.UUID, str] = {}
        self.watermark: datetime | None = None
        self.to_load: list[str] = []
        self.apply_pages = True

    def add(self, kind: RunKind = "first_load", **changes: Any) -> SyncRun:
        topic = RA if kind == "first_load" else None
        run = SyncRun(
            id=uuid.uuid4(),
            kind=kind,
            topic_id=topic,
            status="running",
            query=TrialQuery(mesh_id=topic),
            started_at=NOW - timedelta(minutes=1),
            heartbeat_at=NOW - timedelta(minutes=1),
            next_page_seq=0,
            page_token=None,
            total_count=None,
            fetched=0,
            new_versions=0,
        )
        run = dataclasses.replace(run, **changes)
        self.runs[run.id] = run
        return run

    def _set(self, run_id: uuid.UUID, **changes: Any) -> SyncRun:
        self.runs[run_id] = dataclasses.replace(self.runs[run_id], **changes)
        return self.runs[run_id]

    async def start_run(
        self, kind: RunKind, topic_id: str | None, query: TrialQuery, stale_before: datetime
    ) -> SyncRun:
        for run in self.runs.values():
            if run.status == "running" and (run.kind, run.topic_id) == (kind, topic_id):
                raise SyncAlreadyRunning(topic_id or kind)
        return self.add(kind, topic_id=topic_id, query=query, started_at=NOW, heartbeat_at=NOW)

    async def get_run(self, run_id: uuid.UUID) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_page(
        self,
        run_id: uuid.UUID,
        page_seq: int,
        snapshots: Sequence[TrialSnapshot],
        *,
        next_page_token: str | None,
        total_count: int | None,
        keep: KeepRule,
    ) -> SavePageResult:
        run = self.runs[run_id]
        if not self.apply_pages or run.status != "running" or run.next_page_seq != page_seq:
            return SavePageResult(applied=False)
        self.saved.append((page_seq, list(snapshots), keep))
        self.seen.setdefault(run_id, set()).update(s.nct_id for s in snapshots)
        run = self._set(
            run_id,
            next_page_seq=page_seq + 1,
            page_token=next_page_token,
            heartbeat_at=NOW,
            fetched=run.fetched + len(snapshots),
            total_count=total_count if total_count is not None else run.total_count,
        )
        finished = None
        if next_page_token is None:
            finished = await self.finish_run(run_id)
        return SavePageResult(applied=True, stored=len(snapshots), finished=finished)

    async def restart_run(self, run_id: uuid.UUID, page_seq: int) -> bool:
        run = self.runs[run_id]
        if run.status != "running" or run.next_page_seq != page_seq:
            return False
        self._set(run_id, next_page_seq=page_seq + 1, page_token=None, heartbeat_at=NOW)
        return True

    async def finish_run(self, run_id: uuid.UUID) -> FinishedRun | None:
        if self.runs[run_id].status != "running":
            return None
        run = self._set(run_id, status="succeeded")
        return FinishedRun(run=run, distinct_trials=len(self.seen.pop(run_id, set())))

    async def fail_run(self, run_id: uuid.UUID, error: str) -> bool:
        if self.runs[run_id].status != "running":
            return False
        self._set(run_id, status="failed")
        self.errors[run_id] = error
        return True

    async def daily_watermark(self) -> datetime | None:
        return self.watermark

    async def followed_topic_ids(self) -> frozenset[str]:
        return frozenset()

    async def topics_to_load(self) -> list[str]:
        return list(self.to_load)

    async def claim_stale_runs(self, stale_before: datetime) -> list[SyncRun]:
        stale = [
            r for r in self.runs.values() if r.status == "running" and r.heartbeat_at < stale_before
        ]
        return [self._set(r.id, heartbeat_at=NOW) for r in stale]


def page(
    *studies: Mapping[str, Any], token: str | None = None, total: int | None = None
) -> TrialPage:
    return TrialPage(studies=list(studies), next_page_token=token, total_count=total)


def build(
    *results: TrialPage | Exception, repo: FakeRepository | None = None
) -> tuple[IngestService, FakeSource, FakeRepository, FakeQueue]:
    source, queue = FakeSource(*results), FakeQueue()
    repo = repo or FakeRepository()
    service = IngestService(source, repo, queue, LIMITS, clock=lambda: NOW)
    return service, source, repo, queue


# A page that is due


async def test_first_page_is_fetched_with_the_frozen_query_and_chains_the_next() -> None:
    service, source, repo, queue = build(page(A, B, token="t1", total=3))
    run = repo.add()

    outcome = await service.handle_page(PageTask(run.id, 0))

    assert outcome is PageOutcome.STORED
    assert source.calls == [(TrialQuery(mesh_id=RA), None)]
    ((seq, snapshots, keep),) = repo.saved
    assert (seq, [s.nct_id for s in snapshots], keep) == (
        0,
        ["NCT01711359", "NCT00650767"],
        KeepRule.ALL,
    )
    assert queue.sent == [PageTask(run.id, 1)]


async def test_a_later_page_uses_the_checkpoint_token() -> None:
    service, source, repo, queue = build(page(B, token="t2"))
    run = repo.add(next_page_seq=1, page_token="t1")

    await service.handle_page(PageTask(run.id, 1))

    assert source.calls == [(run.query, "t1")]
    assert queue.sent == [PageTask(run.id, 2)]


async def test_the_daily_run_keeps_followed_or_tracked_trials() -> None:
    service, _, repo, _ = build(page(A))
    run = repo.add("daily", query=TrialQuery(since=date(2026, 12, 8)))

    await service.handle_page(PageTask(run.id, 0))

    assert repo.saved[0][2] is KeepRule.FOLLOWED_OR_TRACKED


async def test_the_last_page_finishes_the_run_and_sends_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service, _, repo, queue = build(page(A, B, total=2))
    run = repo.add()

    with caplog.at_level(logging.INFO, "trialradar.ingest"):
        outcome = await service.handle_page(PageTask(run.id, 0))

    assert outcome is PageOutcome.FINISHED
    assert queue.sent == []
    assert repo.runs[run.id].status == "succeeded"
    finished = next(r for r in caplog.records if r.message == "Sync run finished")
    assert (finished.distinct_trials, finished.total_count) == (2, 2)  # type: ignore[attr-defined]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


async def test_fewer_distinct_trials_than_the_total_is_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service, _, repo, _ = build(page(A, A, total=3))
    run = repo.add()

    with caplog.at_level(logging.INFO, "trialradar.ingest"):
        await service.handle_page(PageTask(run.id, 0))

    (warning,) = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert warning.message == "Sync run saw fewer distinct trials than the source counted"
    assert (warning.distinct_trials, warning.total_count) == (1, 3)  # type: ignore[attr-defined]


async def test_a_study_without_an_nct_id_is_skipped_with_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broken: dict[str, Any] = {"protocolSection": {"identificationModule": {}}}
    service, _, repo, _ = build(page(A, broken, token="t"))
    run = repo.add()

    with caplog.at_level(logging.WARNING, "trialradar.ingest"):
        await service.handle_page(PageTask(run.id, 0))

    assert [s.nct_id for s in repo.saved[0][1]] == ["NCT01711359"]
    assert caplog.records[0].count == 1  # type: ignore[attr-defined]


# Messages that are not due: acked without calling the source


async def test_a_message_for_a_run_that_is_not_running_is_acked() -> None:
    service, source, repo, queue = build()
    done = repo.add(status="succeeded")

    assert await service.handle_page(PageTask(done.id, 0)) is PageOutcome.NOT_RUNNING
    assert await service.handle_page(PageTask(uuid.uuid4(), 0)) is PageOutcome.NOT_RUNNING
    assert source.calls == [] and queue.sent == []


async def test_an_older_page_is_a_duplicate() -> None:
    service, source, repo, queue = build()
    run = repo.add(next_page_seq=3, heartbeat_at=NOW - timedelta(hours=1))

    assert await service.handle_page(PageTask(run.id, 1)) is PageOutcome.DUPLICATE
    assert source.calls == [] and queue.sent == []


async def test_a_duplicate_of_the_last_page_of_a_busy_run_sends_nothing() -> None:
    service, source, repo, queue = build()
    run = repo.add(next_page_seq=3, heartbeat_at=NOW - timedelta(seconds=30))

    assert await service.handle_page(PageTask(run.id, 2)) is PageOutcome.DUPLICATE
    assert source.calls == [] and queue.sent == []


async def test_a_duplicate_of_the_last_page_of_a_quiet_run_resends_the_next() -> None:
    """The function died after storing page 2 and before sending page 3: SQS
    redelivers page 2 after the visibility timeout."""
    service, source, repo, queue = build()
    run = repo.add(next_page_seq=3, heartbeat_at=NOW - timedelta(minutes=18))

    assert await service.handle_page(PageTask(run.id, 2)) is PageOutcome.RESENT
    assert source.calls == []
    assert queue.sent == [PageTask(run.id, 3)]


async def test_a_page_ahead_of_the_checkpoint_is_acked_with_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service, source, repo, _ = build()
    run = repo.add(next_page_seq=1)

    with caplog.at_level(logging.WARNING, "trialradar.ingest"):
        assert await service.handle_page(PageTask(run.id, 4)) is PageOutcome.AHEAD

    assert source.calls == []
    assert caplog.records[0].next_page_seq == 1  # type: ignore[attr-defined]


async def test_a_concurrent_delivery_that_lost_the_lock_sends_nothing() -> None:
    service, source, repo, queue = build(page(A, token="t"))
    run = repo.add()
    repo.apply_pages = False  # the other delivery stored the page first

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.DUPLICATE
    assert len(source.calls) == 1 and queue.sent == []


# Errors and guards


async def test_an_invalid_token_restarts_the_run_from_a_first_page() -> None:
    service, _, repo, queue = build(InvalidPageToken("Incorrect pageToken format"))
    run = repo.add(next_page_seq=4, page_token="expired")

    assert await service.handle_page(PageTask(run.id, 4)) is PageOutcome.RESTARTED

    restarted = repo.runs[run.id]
    assert (restarted.next_page_seq, restarted.page_token) == (5, None)
    assert queue.sent == [PageTask(run.id, 5)]


async def test_a_permanent_source_error_fails_the_run(caplog: pytest.LogCaptureFixture) -> None:
    service, _, repo, queue = build(TrialSourceError("HTTP 400: bad filter"))
    run = repo.add()

    with caplog.at_level(logging.ERROR, "trialradar.ingest"):
        assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.FAILED

    assert repo.runs[run.id].status == "failed"
    assert repo.errors[run.id] == "source rejected the request: HTTP 400: bad filter"
    assert queue.sent == []
    assert caplog.records[0].sync_run_id == str(run.id)  # type: ignore[attr-defined]


async def test_an_unavailable_source_raises_so_the_queue_retries() -> None:
    service, _, repo, queue = build(TrialSourceUnavailable("after 3 attempt(s): HTTP 503"))
    run = repo.add()

    with pytest.raises(TrialSourceUnavailable):
        await service.handle_page(PageTask(run.id, 0))

    assert repo.runs[run.id].status == "running"
    assert repo.runs[run.id].next_page_seq == 0
    assert queue.sent == []


async def test_a_first_load_over_the_topic_limit_fails_before_storing() -> None:
    service, _, repo, queue = build(page(A, token="t", total=25_001))
    run = repo.add()

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.FAILED

    assert repo.saved == [] and queue.sent == []
    assert repo.errors[run.id] == "total_count 25001 exceeds topic_max_studies 25000"


async def test_the_daily_run_has_no_topic_limit() -> None:
    service, _, repo, _ = build(page(A, token="t", total=25_001))
    run = repo.add("daily", query=TrialQuery(since=date(2026, 12, 8)))

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.STORED


async def test_the_page_limit_fails_the_run_without_fetching() -> None:
    service, source, repo, _ = build()
    run = repo.add(next_page_seq=60, page_token="t")

    assert await service.handle_page(PageTask(run.id, 60)) is PageOutcome.FAILED

    assert source.calls == []
    assert repo.errors[run.id] == "page limit reached: 60 pages"


async def test_a_catalog_run_is_not_handled_by_the_page_chain() -> None:
    service, source, repo, _ = build()
    run = repo.add("catalog", query=TrialQuery())

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.FAILED
    assert source.calls == []


async def test_logs_carry_no_page_token_or_query(caplog: pytest.LogCaptureFixture) -> None:
    service, _, repo, _ = build(page(A, token="SECRET-NEXT", total=9))
    run = repo.add(next_page_seq=1, page_token="SECRET-CURRENT")

    with caplog.at_level(logging.DEBUG):
        await service.handle_page(PageTask(run.id, 1))

    for record in caplog.records:
        values = " ".join(str(v) for v in vars(record).values())
        assert "SECRET" not in values
        assert RA not in record.getMessage()
        assert not hasattr(record, "query")


# Starting and planning runs


async def test_start_first_load_freezes_the_topic_query_and_sends_page_zero() -> None:
    service, _, _, queue = build()

    run = await service.start_first_load(RA)

    assert run is not None and run.query == TrialQuery(mesh_id=RA)
    assert queue.sent == [PageTask(run.id, 0)]
    assert await service.start_first_load(RA) is None, "already running"
    assert len(queue.sent) == 1


def test_the_daily_query_starts_the_day_before_the_watermark() -> None:
    assert daily_query(datetime(2026, 12, 9, 5, 30, tzinfo=UTC)) == TrialQuery(
        since=date(2026, 12, 8)
    )
    # A watermark stored in another zone is read as UTC.
    other_zone = datetime(2026, 12, 9, 1, 0, tzinfo=UTC).astimezone(
        datetime.now(UTC).astimezone().tzinfo
    )
    assert daily_query(other_zone) == TrialQuery(since=date(2026, 12, 8))


async def test_plan_daily_resumes_stale_runs_loads_new_topics_and_starts_the_daily() -> None:
    repo = FakeRepository()
    stale = repo.add(next_page_seq=7, page_token="t7", heartbeat_at=NOW - timedelta(hours=3))
    repo.to_load = ["D006073", "D013167"]
    repo.watermark = datetime(2026, 12, 9, 6, 0, tzinfo=UTC)
    service, _, repo, queue = build(repo=repo)

    result = await service.plan_daily()

    assert (result.resumed, result.first_loads, result.daily_started) == (1, 2, True)
    assert queue.sent[0] == PageTask(stale.id, 7)
    started = [repo.runs[task.sync_run_id] for task in queue.sent[1:]]
    assert [(r.kind, r.topic_id, r.query) for r in started] == [
        ("first_load", "D006073", TrialQuery(mesh_id="D006073")),
        ("first_load", "D013167", TrialQuery(mesh_id="D013167")),
        ("daily", None, TrialQuery(since=date(2026, 12, 8))),
    ]
    assert all(task.page_seq == 0 for task in queue.sent[1:])


async def test_plan_daily_starts_no_daily_before_anything_was_loaded() -> None:
    service, _, _, queue = build()

    result = await service.plan_daily()

    assert (result.resumed, result.first_loads, result.daily_started) == (0, 0, False)
    assert queue.sent == []


async def test_plan_daily_leaves_a_live_daily_run_alone() -> None:
    repo = FakeRepository()
    live = repo.add("daily", query=TrialQuery(since=date(2026, 12, 8)))
    repo.watermark = NOW - timedelta(days=1)
    service, _, _, queue = build(repo=repo)

    result = await service.plan_daily()

    assert not result.daily_started
    assert queue.sent == []
    assert repo.runs[live.id].status == "running"
