"""IngestService with the real repository on Postgres; the source and the
queue are fakes (no network, no SQS)."""

import copy
import json
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import PageTask, TrialPage, TrialQuery
from trialradar.db.models import (
    PendingFetch,
    SyncRun,
    Topic,
    Trial,
    TrialTopic,
    TrialVersion,
    User,
    UserTopic,
)
from trialradar.db.sync import SqlSyncRepository
from trialradar.ingest.service import IngestLimits, IngestService, PageOutcome

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
RA = "D001172"
LIMITS = IngestLimits(
    stale_after=timedelta(hours=2),
    resend_after=timedelta(minutes=5),
    topic_max_studies=25_000,
    catalog_max_studies=700_000,
    backfill_max_ids=20_000,
    ids_per_request=400,
    max_pages={"first_load": 60, "daily": 60, "catalog": 1_400, "backfill": 50},
)


def study(nct_id: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((FIXTURES / f"{nct_id}.json").read_text())
    return loaded


class ScriptedSource:
    def __init__(self, *pages: TrialPage) -> None:
        self.pages = list(pages)
        self.calls: list[tuple[TrialQuery, str | None]] = []

    async def fetch_page(self, query: TrialQuery, page_token: str | None) -> TrialPage:
        self.calls.append((query, page_token))
        return self.pages.pop(0)

    async def fetch_catalog_page(self, page_token: str | None) -> TrialPage:
        self.calls.append((TrialQuery(), page_token))
        return self.pages.pop(0)


class ListQueue:
    def __init__(self) -> None:
        self.sent: list[PageTask] = []

    async def send_page(self, task: PageTask) -> None:
        self.sent.append(task)

    async def request_detection(self) -> None:
        pass


@pytest.fixture
async def factory(session_factory: Factory) -> AsyncIterator[Factory]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.execute(insert(Topic).values(mesh_id=RA, term="Arthritis, Rheumatoid"))
        await session.commit()
    yield session_factory


async def add_succeeded(factory: Factory, kind: str, topic: str | None, started: datetime) -> None:
    async with factory() as session:
        await session.execute(
            insert(SyncRun).values(
                kind=kind,
                topic_id=topic,
                status="succeeded",
                started_at=started,
                query=TrialQuery().to_json(),
            )
        )
        await session.commit()


async def test_a_watermark_change_mid_run_does_not_change_page_two_query(
    factory: Factory,
) -> None:
    await add_succeeded(factory, "catalog", None, datetime.now(UTC))  # not due
    await add_succeeded(factory, "daily", None, datetime(2026, 12, 8, 6, tzinfo=UTC))
    source = ScriptedSource(
        TrialPage([study("NCT01711359")], next_page_token="t1", total_count=2),
        TrialPage([study("NCT00650767")], next_page_token=None, total_count=None),
    )
    queue = ListQueue()
    service = IngestService(source, SqlSyncRepository(factory), queue, LIMITS)

    await service.plan_daily()
    (first,) = queue.sent
    assert await service.handle_page(first) is PageOutcome.STORED
    # Meanwhile a later daily run succeeds: the watermark moves to 12-10.
    await add_succeeded(factory, "daily", None, datetime(2026, 12, 10, 6, tzinfo=UTC))
    assert await service.handle_page(queue.sent[1]) is PageOutcome.FINISHED

    frozen = TrialQuery(since=date(2026, 12, 7))
    assert source.calls == [(frozen, None), (frozen, "t1")]


async def test_a_followed_topic_is_first_loaded_page_by_page(factory: Factory) -> None:
    await add_succeeded(factory, "catalog", None, datetime.now(UTC))  # not due
    async with factory() as session:
        user_id = await session.scalar(insert(User).values(cognito_sub="sub-1").returning(User.id))
        await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id=RA))
        await session.commit()
    source = ScriptedSource(
        TrialPage([study("NCT01711359")], next_page_token="t1", total_count=2),
        TrialPage([study("NCT00650767")], next_page_token=None, total_count=None),
    )
    queue = ListQueue()
    service = IngestService(source, SqlSyncRepository(factory), queue, LIMITS)

    plan = await service.plan_daily()
    assert (plan.first_loads, plan.daily_started) == (1, False)
    while queue.sent:
        await service.handle_page(queue.sent.pop(0))

    async with factory() as session:
        run = await session.scalar(select(SyncRun).where(SyncRun.kind == "first_load"))
        loaded_at = await session.scalar(select(Topic.loaded_at))
        trials = set(await session.scalars(select(Trial.nct_id)))
        versions = list(await session.scalars(select(TrialVersion.version)))
    assert run is not None
    assert (run.status, run.next_page_seq, run.fetched, run.total_count) == ("succeeded", 2, 2, 2)
    assert loaded_at == run.started_at
    assert trials == {"NCT01711359", "NCT00650767"}
    assert versions == [1, 1]
    assert source.calls == [(TrialQuery(mesh_id=RA), None), (TrialQuery(mesh_id=RA), "t1")]

    # The next plan starts the daily run from this first load.
    assert (await service.plan_daily()).daily_started


async def test_a_drifted_tracked_trial_is_refetched_by_the_backfill(factory: Factory) -> None:
    """NLM recodes a trial's MeSH without a new update date: the daily run never
    sees it, the catalog finds the drift, the backfill re-fetches it and
    save_page brings trial_topics and derived in line with the source."""
    original = study("NCT01711359")
    recoded = copy.deepcopy(original)
    recoded["derivedSection"]["conditionBrowseModule"] = {
        "meshes": [{"id": "D006073", "term": "Gout"}],
        "ancestors": [{"id": "D007592", "term": "Joint Diseases"}],
    }
    repo = SqlSyncRepository(factory)
    queue = ListQueue()
    source = ScriptedSource(
        TrialPage([original], next_page_token=None, total_count=1),  # first load
        TrialPage([recoded], next_page_token=None, total_count=1),  # catalog
        TrialPage([recoded], next_page_token=None, total_count=1),  # backfill
    )
    service = IngestService(source, repo, queue, LIMITS)

    await service.start_first_load(RA)
    await service.handle_page(queue.sent.pop(0))
    catalog = await repo.start_run("catalog", None, TrialQuery(), datetime(2000, 1, 1, tzinfo=UTC))
    assert await service.handle_page(PageTask(catalog.id, 0)) is PageOutcome.FINISHED

    async with factory() as session:
        assert list(await session.scalars(select(PendingFetch.nct_id))) == []
    (backfill_task,) = queue.sent
    backfill = await repo.get_run(backfill_task.sync_run_id)
    assert backfill is not None and backfill.query.nct_ids == ("NCT01711359",)
    assert await service.handle_page(queue.sent.pop(0)) is PageOutcome.FINISHED

    async with factory() as session:
        topics = set(
            await session.scalars(
                select(TrialTopic.mesh_id).where(TrialTopic.nct_id == "NCT01711359")
            )
        )
        derived = await session.scalar(select(Trial.derived).where(Trial.nct_id == "NCT01711359"))
        versions = list(await session.scalars(select(TrialVersion.version)))
    assert topics == {"D006073", "D007592"}
    assert derived == recoded["derivedSection"]
    assert versions == [1], "MeSH is not hashed: no new version"
    assert source.calls[-1] == (TrialQuery(nct_ids=("NCT01711359",)), None)


async def test_plan_daily_twice_in_a_row_starts_nothing_twice(factory: Factory) -> None:
    """A Scheduler retry or a `make plan` next to the scheduled one is harmless."""
    async with factory() as session:
        await session.execute(insert(Topic).values(mesh_id="D006073", term="Gout"))
        user_id = await session.scalar(insert(User).values(cognito_sub="sub-2").returning(User.id))
        await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id="D006073"))
        await session.execute(insert(PendingFetch).values(nct_id="NCT01711359", reason="missing"))
        await session.commit()
    await add_succeeded(factory, "first_load", RA, datetime(2026, 12, 9, 6, tzinfo=UTC))
    queue = ListQueue()
    service = IngestService(ScriptedSource(), SqlSyncRepository(factory), queue, LIMITS)

    first = await service.plan_daily()
    runs_after_first = await running_runs(factory)
    sent_after_first = list(queue.sent)
    second = await service.plan_daily()

    assert (first.first_loads, first.daily_started, first.catalog_started) == (1, True, True)
    assert first.backfill_started
    assert sorted(runs_after_first) == ["backfill", "catalog", "daily", "first_load:D006073"]
    assert (second.resumed, second.first_loads) == (0, 0)
    assert not (second.daily_started or second.catalog_started or second.backfill_started)
    assert await running_runs(factory) == runs_after_first
    assert queue.sent == sent_after_first, "no message sent twice"


async def running_runs(factory: Factory) -> list[str]:
    async with factory() as session:
        rows = await session.execute(
            select(SyncRun.kind, SyncRun.topic_id).where(SyncRun.status == "running")
        )
        return sorted(f"{kind}:{topic}" if topic else kind for kind, topic in rows)


async def test_a_long_daily_gap_falls_back_to_reloads_that_run(factory: Factory) -> None:
    """Weeks without a successful daily run: page 0 reports more studies than
    the daily budget, so the run fetches nothing, the followed topic reloads
    page by page, and the watermark moves on."""
    await add_succeeded(factory, "catalog", None, datetime.now(UTC))  # not due
    await add_succeeded(factory, "daily", None, datetime(2026, 9, 1, 6, tzinfo=UTC))
    async with factory() as session:
        user_id = await session.scalar(insert(User).values(cognito_sub="sub-1").returning(User.id))
        await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id=RA))
        await session.execute(update(Topic).values(loaded_at=datetime(2026, 8, 1, tzinfo=UTC)))
        await session.commit()
    budget = LIMITS.max_pages["daily"] * LIMITS.page_size
    source = ScriptedSource(
        TrialPage([study("NCT01711359")], next_page_token="t1", total_count=budget + 1),
        TrialPage([study("NCT01711359")], next_page_token="r1", total_count=2),
        TrialPage([study("NCT00650767")], next_page_token=None, total_count=None),
    )
    queue = ListQueue()
    repo = SqlSyncRepository(factory)
    service = IngestService(source, repo, queue, LIMITS)

    plan = await service.plan_daily()
    assert (plan.first_loads, plan.daily_started) == (0, True)
    outcomes = []
    while queue.sent:
        outcomes.append(await service.handle_page(queue.sent.pop(0)))

    assert outcomes == [PageOutcome.FINISHED, PageOutcome.STORED, PageOutcome.FINISHED]
    async with factory() as session:
        daily = await session.scalar(
            select(SyncRun)
            .where(SyncRun.kind == "daily", SyncRun.status == "succeeded")
            .order_by(SyncRun.started_at.desc())
        )
        topic = await session.get(Topic, RA)
        stored = list(await session.scalars(select(Trial.nct_id).order_by(Trial.nct_id)))
    assert daily is not None and daily.fallback and daily.fetched == 0
    assert topic is not None and topic.loaded_at is not None
    assert topic.reload_requested_at is not None and topic.loaded_at > topic.reload_requested_at
    assert stored == ["NCT00650767", "NCT01711359"]
    assert await repo.daily_watermark() == daily.started_at
    assert await repo.topics_to_load() == []
