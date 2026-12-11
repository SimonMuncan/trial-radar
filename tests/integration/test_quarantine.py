"""SqlQuarantine (make quarantine, make quarantine-release) against Postgres."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.db.models import PendingFetch, QuarantinedTrial, Topic
from trialradar.db.quarantine import HeldTopic, Released, SqlQuarantine

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]
RA, GOUT = "D001172", "D006073"
FAILED = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)


@pytest.fixture
async def quarantine(session_factory: Factory) -> AsyncIterator[SqlQuarantine]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.execute(text("TRUNCATE quarantined_trials"))
        await session.execute(
            insert(Topic).values(
                [
                    {
                        "mesh_id": RA,
                        "term": "Arthritis, Rheumatoid",
                        "load_failures": 4,
                        "last_load_failed_at": FAILED,
                    },
                    {
                        "mesh_id": GOUT,
                        "term": "Gout",
                        "load_failures": 1,
                        "last_load_failed_at": FAILED,
                    },
                ]
            )
        )
        await session.execute(
            insert(QuarantinedTrial).values(
                [
                    {
                        "nct_id": "NCT00000001",
                        "reason": "data_error",
                        "error": "DataError: unsupported Unicode escape",
                        "last_seen_at": FAILED,
                    },
                    {
                        "nct_id": "NCT00000002",
                        "reason": "retry_exhausted",
                        "error": "in 3 failed backfills; last: boom",
                        "last_seen_at": FAILED,
                    },
                ]
            )
        )
        await session.execute(
            insert(PendingFetch).values(nct_id="NCT00000002", reason="missing", attempts=2)
        )
        await session.commit()
    yield SqlQuarantine(session_factory, max_attempts=3, max_backoff=timedelta(days=7))


async def pending(factory: Factory) -> dict[str, tuple[str, int]]:
    async with factory() as session:
        rows = await session.execute(
            select(PendingFetch.nct_id, PendingFetch.reason, PendingFetch.attempts)
        )
        return {nct_id: (reason, attempts) for nct_id, reason, attempts in rows}


async def test_held_lists_quarantined_trials_and_topics_at_the_maximum(
    quarantine: SqlQuarantine,
) -> None:
    trials, topics = await quarantine.held()

    assert [(t.nct_id, t.reason, t.next_retry_at) for t in trials] == [
        ("NCT00000001", "data_error", None),
        ("NCT00000002", "retry_exhausted", FAILED + timedelta(days=7)),
    ]
    # 4 failures: backoff 2 days. Gout (1 failure, below the maximum) is not held.
    assert topics == [HeldTopic(RA, "Arthritis, Rheumatoid", 4, FAILED, FAILED + timedelta(days=2))]


async def test_releasing_one_trial_queues_it_for_the_next_backfill(
    quarantine: SqlQuarantine, session_factory: Factory
) -> None:
    released = await quarantine.release("NCT00000002")

    assert released == Released(trials=1, topics=0)
    trials, topics = await quarantine.held()
    assert [t.nct_id for t in trials] == ["NCT00000001"]
    assert len(topics) == 1
    assert await pending(session_factory) == {"NCT00000002": ("drift", 0)}


async def test_releasing_one_topic_plans_it_again(
    quarantine: SqlQuarantine, session_factory: Factory
) -> None:
    released = await quarantine.release(RA)

    assert released == Released(trials=0, topics=1)
    async with session_factory() as session:
        row = (
            await session.execute(
                select(Topic.load_failures, Topic.last_load_failed_at).where(Topic.mesh_id == RA)
            )
        ).one()
    assert tuple(row) == (0, None)


async def test_releasing_everything(quarantine: SqlQuarantine, session_factory: Factory) -> None:
    released = await quarantine.release()

    assert released == Released(trials=2, topics=2), "every topic with failures is reset"
    assert await quarantine.held() == ([], [])
    assert set(await pending(session_factory)) == {"NCT00000001", "NCT00000002"}


async def test_anything_but_an_nct_or_mesh_id_is_refused(quarantine: SqlQuarantine) -> None:
    with pytest.raises(ValueError):
        await quarantine.release("'; DROP TABLE trials; --")


async def test_releasing_an_unknown_id_releases_nothing(
    quarantine: SqlQuarantine, session_factory: Factory
) -> None:
    async with session_factory() as session:
        await session.execute(update(Topic).values(load_failures=0))
        await session.commit()

    assert await quarantine.release("NCT09999999") == Released(trials=0, topics=0)
