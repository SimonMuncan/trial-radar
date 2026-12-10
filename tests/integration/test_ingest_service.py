"""IngestService with the real repository on Postgres; the source and the
queue are fakes (no network, no SQS)."""

import json
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import insert, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import PageTask, TrialPage, TrialQuery
from trialradar.db.models import SyncRun, Topic, Trial, TrialVersion, User, UserTopic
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
    max_pages={"first_load": 60, "daily": 60},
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
        raise AssertionError("not used")


class ListQueue:
    def __init__(self) -> None:
        self.sent: list[PageTask] = []

    async def send_page(self, task: PageTask) -> None:
        self.sent.append(task)


@pytest.fixture
async def factory(session_factory: Factory) -> AsyncIterator[Factory]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, trial_topics CASCADE")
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
        run = await session.scalar(select(SyncRun))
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
