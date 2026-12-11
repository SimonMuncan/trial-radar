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
    CatalogPageResult,
    CatalogSwap,
    FinishedRun,
    InvalidPageToken,
    KeepRule,
    PageTask,
    RunKind,
    SavePageResult,
    StaleRuns,
    SyncAlreadyRunning,
    SyncRun,
    TrialPage,
    TrialQuery,
    TrialSourceError,
    TrialSourceUnavailable,
)
from trialradar.domain.versioning import CatalogEntry, TrialSnapshot
from trialradar.ingest.service import (
    IngestLimits,
    IngestService,
    PageOutcome,
    backfill_request,
    daily_query,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
NOW = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)
LIMITS = IngestLimits(
    stale_after=timedelta(hours=2),
    resend_after=timedelta(minutes=5),
    topic_max_studies=25_000,
    catalog_max_studies=700_000,
    backfill_max_ids=20_000,
    ids_per_request=2,
    max_pages={"first_load": 60, "daily": 60, "catalog": 1_400, "backfill": 50},
)
RA = "D001172"
MAX_ATTEMPTS = 3


def study(nct_id: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((FIXTURES / f"{nct_id}.json").read_text())
    return loaded


A = study("NCT01711359")
B = study("NCT00650767")


class FakeSource:
    def __init__(self, *results: TrialPage | Exception) -> None:
        self.results = list(results)
        self.calls: list[tuple[TrialQuery, str | None]] = []
        self.catalog_calls: list[str | None] = []

    async def fetch_page(self, query: TrialQuery, page_token: str | None) -> TrialPage:
        self.calls.append((query, page_token))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    async def fetch_catalog_page(self, page_token: str | None) -> TrialPage:
        self.catalog_calls.append(page_token)
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


class FakeQueue:
    def __init__(self) -> None:
        self.sent: list[PageTask] = []

    async def send_page(self, task: PageTask) -> None:
        self.sent.append(task)

    detections = 0

    async def request_detection(self) -> None:
        self.detections += 1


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
        # A recent catalog by default: tests about the catalog set their own.
        self.last_catalog: datetime | None = NOW - timedelta(days=1)
        self.catalog_pages: list[tuple[int, list[CatalogEntry]]] = []
        self.followed_now_empty: tuple[str, ...] = ()
        self.pending: list[str] = []
        # Followed topics, for the daily fallback's reload requests.
        self.followed: list[str] = []
        self.fallbacks: list[tuple[uuid.UUID, int | None]] = []
        # Trials quarantined by failed backfills whose backoff has passed.
        self.exhausted_due: list[str] = []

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

    async def save_catalog_page(
        self,
        run_id: uuid.UUID,
        page_seq: int,
        entries: Sequence[CatalogEntry],
        *,
        next_page_token: str | None,
        total_count: int | None,
    ) -> CatalogPageResult:
        run = self.runs[run_id]
        if run.status != "running" or run.next_page_seq != page_seq:
            return CatalogPageResult(applied=False)
        self.catalog_pages.append((page_seq, list(entries)))
        self.seen.setdefault(run_id, set()).update(e.nct_id for e in entries)
        self._set(
            run_id,
            next_page_seq=page_seq + 1,
            page_token=next_page_token,
            total_count=total_count if total_count is not None else run.total_count,
        )
        if next_page_token is not None:
            return CatalogPageResult(applied=True, first_seen=len(entries))
        swap = CatalogSwap(topics=7, followed_now_empty=self.followed_now_empty)
        return CatalogPageResult(applied=True, finished=await self.finish_run(run_id), swap=swap)

    async def start_backfill(self, stale_before: datetime, max_ids: int) -> SyncRun | None:
        if any(r.kind == "backfill" and r.status == "running" for r in self.runs.values()):
            raise SyncAlreadyRunning("backfill")
        if not self.pending:
            return None
        ids, self.pending = sorted(self.pending[:max_ids]), self.pending[max_ids:]
        run = await self.start_run("backfill", None, TrialQuery(nct_ids=tuple(ids)), stale_before)
        return self._set(run.id, total_count=len(ids))

    async def last_catalog_started(self) -> datetime | None:
        return self.last_catalog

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

    async def fail_run(self, run_id: uuid.UUID, error: str, *, at_page: int | None = None) -> bool:
        run = self.runs.get(run_id)
        if run is None or run.status != "running":
            return False
        if at_page is not None and run.next_page_seq != at_page:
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

    async def claim_stale_runs(self, stale_before: datetime) -> StaleRuns:
        stale = [
            r for r in self.runs.values() if r.status == "running" and r.heartbeat_at < stale_before
        ]
        failed = [self._set(r.id, status="failed") for r in stale if r.resumes >= MAX_ATTEMPTS]
        resumed = [
            self._set(r.id, heartbeat_at=NOW, resumes=r.resumes + 1)
            for r in stale
            if r.resumes < MAX_ATTEMPTS
        ]
        return StaleRuns(resumed=resumed, failed=failed)

    async def requeue_exhausted_trials(self) -> int:
        due, self.exhausted_due = self.exhausted_due, []
        self.pending.extend(due)
        return len(due)

    async def fall_back_to_reloads(self, run_id: uuid.UUID, total_count: int | None) -> int | None:
        run = self.runs[run_id]
        if run.kind != "daily" or run.status != "running" or run.next_page_seq != 0:
            return None
        self.fallbacks.append((run_id, total_count))
        self.to_load = sorted(set(self.to_load) | set(self.followed))
        self._set(run_id, status="succeeded", total_count=total_count)
        return len(self.followed)


def page(
    *studies: Mapping[str, Any], token: str | None = None, total: int | None = None
) -> TrialPage:
    return TrialPage(studies=list(studies), next_page_token=token, total_count=total)


def build(
    *results: TrialPage | Exception,
    repo: FakeRepository | None = None,
    catalog_auto_start: bool = True,
) -> tuple[IngestService, FakeSource, FakeRepository, FakeQueue]:
    source, queue = FakeSource(*results), FakeQueue()
    repo = repo or FakeRepository()
    service = IngestService(
        source, repo, queue, LIMITS, catalog_auto_start=catalog_auto_start, clock=lambda: NOW
    )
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


async def test_a_page_abandoned_on_its_last_delivery_fails_its_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service, _, repo, _ = build()
    run = repo.add(next_page_seq=2)

    with caplog.at_level(logging.ERROR, "trialradar.ingest"):
        assert await service.abandon_page(PageTask(run.id, 2), "InterfaceError: too many")

    assert repo.runs[run.id].status == "failed"
    assert repo.errors[run.id] == "InterfaceError: too many"
    assert caplog.records[0].page_seq == 2  # type: ignore[attr-defined]


async def test_an_abandoned_page_the_run_has_moved_past_leaves_the_run() -> None:
    """A late duplicate of an older page must not fail a run that went on."""
    service, _, repo, _ = build()
    run = repo.add(next_page_seq=3)

    assert not await service.abandon_page(PageTask(run.id, 2), "boom")

    assert repo.runs[run.id].status == "running"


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


# Catalog runs


def catalog_study(nct_id: str, *meshes: str) -> dict[str, Any]:
    return {
        "protocolSection": {"identificationModule": {"nctId": nct_id}},
        "derivedSection": {
            "conditionBrowseModule": {"meshes": [{"id": m, "term": m} for m in meshes]}
        },
    }


async def test_a_catalog_page_is_counted_and_chains_the_next() -> None:
    service, source, repo, queue = build(
        page(catalog_study("NCT00000001", RA), {"bad": 1}, token="c1", total=615_411)
    )
    run = repo.add("catalog", query=TrialQuery(), next_page_seq=0)

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.STORED

    assert source.catalog_calls == [None] and source.calls == []
    ((seq, entries),) = repo.catalog_pages
    assert (seq, entries) == (0, [CatalogEntry("NCT00000001", {RA: RA})])
    assert queue.sent == [PageTask(run.id, 1)]


async def test_a_catalog_page_uses_the_checkpoint_token() -> None:
    service, source, repo, _ = build(page(catalog_study("NCT00000001"), token="c3"))
    run = repo.add("catalog", query=TrialQuery(), next_page_seq=2, page_token="c2")

    await service.handle_page(PageTask(run.id, 2))

    assert source.catalog_calls == ["c2"]


async def test_a_catalog_over_its_maximum_fails_before_counting() -> None:
    service, _, repo, queue = build(page(token="c1", total=700_001))
    run = repo.add("catalog", query=TrialQuery())

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.FAILED

    assert repo.catalog_pages == [] and queue.sent == []
    assert repo.errors[run.id].startswith("total_count 700001 exceeds catalog_max_studies")


async def test_the_last_catalog_page_warns_about_emptied_topics_and_starts_a_backfill(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service, _, repo, queue = build(page(catalog_study("NCT00000001", RA), total=1))
    repo.followed_now_empty = ("D000001",)
    repo.pending = ["NCT00000009"]
    run = repo.add("catalog", query=TrialQuery())

    with caplog.at_level(logging.INFO, "trialradar.ingest"):
        assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.FINISHED

    (emptied,) = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert emptied.mesh_id == "D000001"  # type: ignore[attr-defined]
    finished = next(r for r in caplog.records if r.message == "Sync run finished")
    assert finished.topics == 7  # type: ignore[attr-defined]
    (backfill_task,) = queue.sent
    backfill = repo.runs[backfill_task.sync_run_id]
    assert (backfill.kind, backfill.query.nct_ids, backfill_task.page_seq) == (
        "backfill",
        ("NCT00000009",),
        0,
    )


# Backfill runs


def test_backfill_batches_come_from_the_frozen_ids_and_the_offset() -> None:
    repo = FakeRepository()
    ids = ("NCT00000001", "NCT00000002", "NCT00000003")
    run = repo.add("backfill", query=TrialQuery(nct_ids=ids))

    assert backfill_request(run, 2) == (TrialQuery(nct_ids=ids[:2]), "2")
    assert backfill_request(dataclasses.replace(run, page_token="2"), 2) == (
        TrialQuery(nct_ids=ids[2:]),
        None,
    )


async def test_a_backfill_fetches_its_batches_and_finishes() -> None:
    ids = ("NCT00650767", "NCT01711359", "NCT03843125")
    service, source, repo, queue = build(page(B, A, total=2), page(study("NCT03843125")))
    run = repo.add("backfill", query=TrialQuery(nct_ids=ids), total_count=3)

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.STORED
    assert await service.handle_page(queue.sent[0]) is PageOutcome.FINISHED

    assert source.calls == [
        (TrialQuery(nct_ids=ids[:2]), None),
        (TrialQuery(nct_ids=ids[2:]), None),
    ]
    assert [keep for _, _, keep in repo.saved] == [KeepRule.ALL, KeepRule.ALL]
    assert repo.runs[run.id].total_count == 3, "the API's per-batch total is not stored"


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


async def test_plan_daily_starts_the_catalog_when_none_succeeded_this_week() -> None:
    repo = FakeRepository()
    repo.last_catalog = NOW - timedelta(days=7)
    service, _, repo, queue = build(repo=repo)

    result = await service.plan_daily()

    assert result.catalog_started
    (task,) = queue.sent
    assert repo.runs[task.sync_run_id].kind == "catalog"


async def test_plan_daily_starts_the_first_catalog_of_a_new_install() -> None:
    repo = FakeRepository()
    repo.last_catalog = None
    service, _, _, _ = build(repo=repo)

    assert (await service.plan_daily()).catalog_started


async def test_plan_daily_skips_a_recent_catalog() -> None:
    repo = FakeRepository()
    repo.last_catalog = NOW - timedelta(days=6, hours=23)
    service, _, _, _ = build(repo=repo)

    assert not (await service.plan_daily()).catalog_started


async def test_plan_daily_starts_a_backfill_when_ids_are_pending() -> None:
    repo = FakeRepository()
    repo.pending = ["NCT00000002", "NCT00000001"]
    service, _, repo, queue = build(repo=repo)

    result = await service.plan_daily()

    assert result.backfill_started
    (task,) = queue.sent
    assert repo.runs[task.sync_run_id].query.nct_ids == ("NCT00000001", "NCT00000002")


async def test_plan_daily_leaves_a_due_catalog_alone_when_auto_start_is_off() -> None:
    repo = FakeRepository()
    repo.last_catalog = None
    service, _, _, queue = build(repo=repo, catalog_auto_start=False)

    assert not (await service.plan_daily()).catalog_started
    assert queue.sent == []


async def test_a_catalog_can_be_started_by_hand_once_at_a_time() -> None:
    service, _, _, queue = build(catalog_auto_start=False)

    run = await service.start_catalog()

    assert run is not None and run.kind == "catalog" and run.query == TrialQuery()
    assert queue.sent == [PageTask(run.id, 0)]
    assert await service.start_catalog() is None


# Giving up on stale runs (the page times out, crashes or its message is lost)


async def test_a_page_that_never_finishes_is_given_up_after_three_resumes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each plan finds the run stale (its page timed out again) and resumes it,
    until the fourth plan fails it instead of resuming it forever."""
    repo = FakeRepository()
    run = repo.add(next_page_seq=4, heartbeat_at=NOW - timedelta(hours=3))
    service, _, repo, queue = build(repo=repo)

    resumed = []
    for _ in range(4):
        result = await service.plan_daily()
        resumed.append(result.resumed)
        # The resumed page times out again: no page saved, heartbeat ages.
        repo._set(run.id, heartbeat_at=NOW - timedelta(hours=3))

    assert resumed == [1, 1, 1, 0]
    assert result.given_up == 1
    assert repo.runs[run.id].status == "failed"
    assert queue.sent == [PageTask(run.id, 4)] * 3
    (error,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert error.getMessage() == "Stale sync run failed: resumed too often without finishing"
    assert error.resumes == 3  # type: ignore[attr-defined]


# Daily run after a long gap


async def test_a_daily_gap_beyond_the_page_budget_reloads_the_followed_topics(
    caplog: pytest.LogCaptureFixture,
) -> None:
    repo = FakeRepository()
    run = repo.add("daily", query=TrialQuery(since=date(2026, 9, 1)))
    repo.followed = ["D006073", RA]
    budget = LIMITS.max_pages["daily"] * LIMITS.page_size
    service, source, repo, queue = build(
        page(study("NCT00650767"), token="t1", total=budget + 1), repo=repo
    )

    with caplog.at_level(logging.WARNING, "trialradar.ingest"):
        outcome = await service.handle_page(PageTask(run.id, 0))

    assert outcome is PageOutcome.FINISHED
    assert repo.fallbacks == [(run.id, budget + 1)]
    assert repo.saved == [], "nothing of the gap is stored"
    assert len(source.calls) == 1
    started = [repo.runs[task.sync_run_id] for task in queue.sent]
    assert [(r.kind, r.topic_id) for r in started] == [
        ("first_load", RA),
        ("first_load", "D006073"),
    ]
    assert caplog.records[0].getMessage() == (
        "Daily gap exceeds the page budget: followed topics reload instead"
    )


async def test_a_daily_gap_within_the_budget_is_fetched() -> None:
    repo = FakeRepository()
    run = repo.add("daily", query=TrialQuery(since=date(2026, 12, 8)))
    repo.followed = [RA]
    budget = LIMITS.max_pages["daily"] * LIMITS.page_size
    service, _, repo, _ = build(page(study("NCT00650767"), total=budget), repo=repo)

    outcome = await service.handle_page(PageTask(run.id, 0))

    assert outcome is PageOutcome.FINISHED
    assert repo.fallbacks == []
    assert len(repo.saved) == 1


async def test_only_the_daily_run_falls_back() -> None:
    """A first load above the budget is not a gap (topic_max_studies decides)."""
    repo = FakeRepository()
    run = repo.add()
    repo.followed = [RA]
    service, _, repo, _ = build(page(study("NCT00650767"), total=70_000), repo=repo)

    outcome = await service.handle_page(PageTask(run.id, 0))

    assert outcome is PageOutcome.FAILED
    assert repo.fallbacks == []


async def test_plan_daily_queues_exhausted_trials_again_before_the_backfill() -> None:
    repo = FakeRepository()
    repo.exhausted_due = ["NCT00000001"]
    service, _, repo, queue = build(repo=repo)

    result = await service.plan_daily()

    assert (result.requeued, result.backfill_started) == (1, True)
    (task,) = queue.sent
    assert repo.runs[task.sync_run_id].query.nct_ids == ("NCT00000001",)


# Change detection triggers


@pytest.mark.parametrize(("new_versions", "detections"), [(3, 1), (0, 0)])
async def test_a_finished_run_asks_for_detection_only_with_new_versions(
    new_versions: int, detections: int
) -> None:
    service, _, repo, queue = build(page(A, total=1))
    run = repo.add(new_versions=new_versions)

    assert await service.handle_page(PageTask(run.id, 0)) is PageOutcome.FINISHED

    assert queue.detections == detections


async def test_plan_daily_always_asks_for_detection() -> None:
    """Reconciliation: a lost detect message is recovered by the next plan."""
    service, _, _, queue = build()

    await service.plan_daily()

    assert queue.detections == 1
