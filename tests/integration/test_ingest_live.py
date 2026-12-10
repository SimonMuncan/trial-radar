"""End to end on the local stack: a plan message on the ingest queue makes the
deployed ingest Lambda first-load a followed topic from the real
ClinicalTrials.gov API. Gout is the smallest followed topic (~335 studies,
one page).

Needs make up, make infra, make migrate and internet (make test-live). Works on
the development database, as the deployed Lambda does: it adds a throwaway user
following gout, resets gout's loaded_at so the plan first-loads it, and deletes
the user afterwards. Trials and runs stay (they are real data).
"""

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import boto3
import pytest
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from trialradar.clients.ingest_queue import Command, encode
from trialradar.config import get_settings
from trialradar.db.models import SyncRun, Topic, TrialTopic, User, UserTopic

pytestmark = [pytest.mark.integration, pytest.mark.live]

GOUT = "D006073"
QUEUE = "trialradar-local-ingest"
TIMEOUT_SECONDS = 300


@pytest.fixture
async def dev_db() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


async def test_a_plan_message_first_loads_a_followed_topic(
    dev_db: async_sessionmaker[AsyncSession],
) -> None:
    sub = f"live-test-{uuid.uuid4()}"
    async with dev_db() as session:
        await session.execute(
            insert(Topic).values(mesh_id=GOUT, term="Gout").on_conflict_do_nothing()
        )
        # A run left over by an earlier, interrupted test would block this one.
        await session.execute(
            update(SyncRun)
            .where(SyncRun.topic_id == GOUT, SyncRun.status == "running")
            .values(status="failed", finished_at=func.now(), error="reset by the live test")
        )
        await session.execute(update(Topic).where(Topic.mesh_id == GOUT).values(loaded_at=None))
        user_id = await session.scalar(insert(User).values(cognito_sub=sub).returning(User.id))
        await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id=GOUT))
        await session.commit()
    started = datetime.now(UTC)

    try:
        sqs = boto3.client("sqs")
        url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
        sqs.send_message(QueueUrl=url, MessageBody=encode(Command("plan_daily")))

        run = None
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            async with dev_db() as session:
                run = await session.scalar(
                    select(SyncRun).where(
                        SyncRun.topic_id == GOUT,
                        SyncRun.kind == "first_load",
                        SyncRun.started_at >= started,
                        SyncRun.status != "running",
                    )
                )
            if run is not None:
                break
            await asyncio.sleep(3)

        assert run is not None, f"no finished first load of gout within {TIMEOUT_SECONDS} s"
        assert (run.status, run.error) == ("succeeded", None)
        assert run.total_count is not None and 0 < run.total_count <= 1_000, "one page"
        assert run.fetched == run.total_count
        async with dev_db() as session:
            loaded_at = await session.scalar(select(Topic.loaded_at).where(Topic.mesh_id == GOUT))
            mapped = await session.scalar(
                select(func.count()).select_from(TrialTopic).where(TrialTopic.mesh_id == GOUT)
            )
        assert loaded_at == run.started_at
        assert mapped is not None and mapped >= run.total_count
    finally:
        async with dev_db() as session:
            await session.execute(delete(User).where(User.cognito_sub == sub))
            await session.commit()
