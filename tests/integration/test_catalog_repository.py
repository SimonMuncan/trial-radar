"""SqlSyncRepository's catalog pages, topic swap, pending_fetch and backfill
runs against Postgres."""

import asyncio
import json
import logging
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import KeepRule, SyncAlreadyRunning, TrialQuery
from trialradar.db.models import (
    CatalogTopic,
    PendingFetch,
    QuarantinedTrial,
    SyncRun,
    SyncRunTrial,
    Topic,
    TrialTopic,
    User,
    UserTopic,
)
from trialradar.db.sync import SqlSyncRepository
from trialradar.domain.versioning import CatalogEntry, snapshot

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
FAR_PAST = datetime(2000, 1, 1, tzinfo=UTC)
RA, GOUT, JOINT = "D001172", "D006073", "D007592"


def study(nct_id: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((FIXTURES / f"{nct_id}.json").read_text())
    return loaded


def entry(nct_id: str, *topics: str) -> CatalogEntry:
    return CatalogEntry(nct_id=nct_id, topics={t: f"Term {t}" for t in topics})


@pytest.fixture
async def repo(session_factory: Factory) -> AsyncIterator[SqlSyncRepository]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.commit()
    yield SqlSyncRepository(session_factory)


async def add_topics(factory: Factory, **counts: int | None) -> None:
    async with factory() as session:
        await session.execute(
            insert(Topic).values(
                [{"mesh_id": m, "term": f"Old {m}", "study_count": c} for m, c in counts.items()]
            )
        )
        await session.commit()


async def follow(factory: Factory, mesh_id: str) -> None:
    async with factory() as session:
        user_id = await session.scalar(
            insert(User).values(cognito_sub=str(uuid.uuid4())).returning(User.id)
        )
        await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id=mesh_id))
        await session.commit()


async def pending(factory: Factory) -> list[str]:
    async with factory() as session:
        return list(
            await session.scalars(select(PendingFetch.nct_id).order_by(PendingFetch.nct_id))
        )


async def reasons(factory: Factory) -> dict[str, str]:
    async with factory() as session:
        return dict((await session.execute(select(PendingFetch.nct_id, PendingFetch.reason))).all())


async def catalog(repo: SqlSyncRepository) -> uuid.UUID:
    return (await repo.start_run("catalog", None, TrialQuery(), FAR_PAST)).id


async def topics(factory: Factory) -> dict[str, tuple[str, int | None]]:
    async with factory() as session:
        rows = await session.execute(select(Topic.mesh_id, Topic.term, Topic.study_count))
        return {mesh_id: (term, count) for mesh_id, term, count in rows}


async def track(repo: SqlSyncRepository, factory: Factory, nct_id: str) -> None:
    """Store a fixture trial through save_page, as a first load would."""
    async with factory() as session:
        await session.execute(
            pg_insert(Topic)
            .values(mesh_id=RA, term="Arthritis, Rheumatoid")
            .on_conflict_do_nothing()
        )
        await session.commit()
    run = await repo.start_run("first_load", RA, TrialQuery(mesh_id=RA), FAR_PAST)
    await repo.save_page(
        run.id,
        0,
        [snapshot(study(nct_id))],
        next_page_token=None,
        total_count=1,
        keep=KeepRule.ALL,
    )


# Counting


async def test_each_study_counts_once_across_restart_repeats_and_duplicates(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await catalog(repo)
    page0 = [entry("NCT00000001", RA, JOINT), entry("NCT00000002", GOUT, JOINT)]

    first = await repo.save_catalog_page(run_id, 0, page0, next_page_token="t1", total_count=3)
    assert not (
        await repo.save_catalog_page(run_id, 0, page0, next_page_token="t1", total_count=3)
    ).applied, "duplicate delivery"
    assert await repo.restart_run(run_id, 1)  # invalid token: page 0 again
    again = await repo.save_catalog_page(
        run_id, 2, [*page0, page0[0]], next_page_token="t2", total_count=3
    )
    await repo.save_catalog_page(
        run_id, 3, [entry("NCT00000003", RA), page0[1]], next_page_token="t3", total_count=None
    )

    assert (first.first_seen, again.first_seen) == (2, 0)
    async with session_factory() as session:
        staged = dict(
            (await session.execute(select(CatalogTopic.mesh_id, CatalogTopic.study_count))).all()
        )
    assert staged == {RA: 2, GOUT: 1, JOINT: 2}


async def test_the_last_page_swaps_counts_into_topics_and_finishes(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, **{RA: 5, GOUT: 9, "D000001": None})
    await follow(session_factory, GOUT)
    await follow(session_factory, "D000001")
    run_id = await catalog(repo)
    await repo.save_catalog_page(
        run_id, 0, [entry("NCT00000001", RA, JOINT)], next_page_token="t1", total_count=2
    )

    last = await repo.save_catalog_page(
        run_id, 1, [entry("NCT00000002", RA)], next_page_token=None, total_count=None
    )

    assert last.finished is not None and last.swap is not None
    assert last.finished.run.status == "succeeded"
    assert last.finished.distinct_trials == 2
    assert last.swap.topics == 2
    assert last.swap.followed_now_empty == ("D000001", GOUT)
    assert await topics(session_factory) == {
        RA: (f"Term {RA}", 2),  # updated, term from the source
        JOINT: (f"Term {JOINT}", 1),  # new
        GOUT: (f"Old {GOUT}", 0),  # gone from the catalog: 0, kept
        "D000001": ("Old D000001", 0),
    }
    async with session_factory() as session:
        refreshed = set(await session.scalars(select(Topic.refreshed_at)))
        staged = await session.scalar(select(CatalogTopic.mesh_id).limit(1))
        seen = await session.scalar(select(SyncRunTrial.nct_id).limit(1))
    assert refreshed == {last.finished.run.started_at}
    assert staged is None and seen is None
    assert await repo.last_catalog_started() == last.finished.run.started_at


async def test_a_topic_already_at_zero_is_not_reported_again(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, **{GOUT: 0})
    await follow(session_factory, GOUT)
    run_id = await catalog(repo)

    last = await repo.save_catalog_page(
        run_id, 0, [entry("NCT00000001", RA)], next_page_token=None, total_count=1
    )

    assert last.swap is not None and last.swap.followed_now_empty == ()


# Reconciliation into pending_fetch


async def test_untracked_trials_of_followed_topics_are_queued(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, **{RA: 1})
    await follow(session_factory, RA)
    run_id = await catalog(repo)

    result = await repo.save_catalog_page(
        run_id,
        0,
        [entry("NCT00000001", RA, JOINT), entry("NCT00000002", GOUT), entry("NCT00000003")],
        next_page_token="t",
        total_count=3,
    )

    assert (result.missing, result.drifted) == (1, 0)
    assert await reasons(session_factory) == {"NCT00000001": "missing"}


async def test_a_tracked_trial_with_drifted_topics_is_queued_and_not_rewritten(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await track(repo, session_factory, "NCT01711359")
    await track(repo, session_factory, "NCT00650767")
    async with session_factory() as session:
        stored_a = set(
            await session.scalars(
                select(TrialTopic.mesh_id).where(TrialTopic.nct_id == "NCT01711359")
            )
        )
        stored_b = set(
            await session.scalars(
                select(TrialTopic.mesh_id).where(TrialTopic.nct_id == "NCT00650767")
            )
        )
    run_id = await catalog(repo)

    result = await repo.save_catalog_page(
        run_id,
        0,
        [entry("NCT01711359", *stored_a, GOUT), entry("NCT00650767", *stored_b)],
        next_page_token="t",
        total_count=2,
    )

    assert (result.missing, result.drifted) == (0, 1)
    assert await reasons(session_factory) == {"NCT01711359": "drift"}
    async with session_factory() as session:
        after = set(
            await session.scalars(
                select(TrialTopic.mesh_id).where(TrialTopic.nct_id == "NCT01711359")
            )
        )
    assert after == stored_a, "the catalog never writes trial_topics"


async def test_pending_fetches_survive_a_failed_catalog_run(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, **{RA: 1})
    await follow(session_factory, RA)
    run_id = await catalog(repo)
    await repo.save_catalog_page(
        run_id, 0, [entry("NCT00000001", RA)], next_page_token="t", total_count=600_000
    )

    await repo.fail_run(run_id, "boom")

    assert await pending(session_factory) == ["NCT00000001"]
    async with session_factory() as session:
        assert await session.scalar(select(CatalogTopic.mesh_id).limit(1)) is None


# Backfill runs


async def queue(factory: Factory, *nct_ids: str, reason: str = "missing") -> None:
    start = datetime.now(UTC)
    async with factory() as session:
        await session.execute(
            insert(PendingFetch).values(
                [
                    {"nct_id": n, "reason": reason, "found_at": start + timedelta(seconds=i)}
                    for i, n in enumerate(nct_ids)
                ]
            )
        )
        await session.commit()


async def test_a_backfill_takes_the_oldest_ids_up_to_its_cap(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await queue(session_factory, "NCT00000003", "NCT00000001", "NCT00000002")

    run = await repo.start_backfill(FAR_PAST, max_ids=2)

    assert run is not None
    assert (run.kind, run.topic_id, run.total_count) == ("backfill", None, 2)
    assert run.query == TrialQuery(nct_ids=("NCT00000001", "NCT00000003"))
    assert await pending(session_factory) == ["NCT00000002"]


async def test_no_backfill_without_pending_ids_and_one_at_a_time(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    assert await repo.start_backfill(FAR_PAST, max_ids=10) is None

    await queue(session_factory, "NCT00000001")
    assert await repo.start_backfill(FAR_PAST, max_ids=10) is not None
    await queue(session_factory, "NCT00000002")
    with pytest.raises(SyncAlreadyRunning):
        await repo.start_backfill(FAR_PAST, max_ids=10)
    assert await pending(session_factory) == ["NCT00000002"]


async def test_a_backfill_failing_midway_loses_no_ids(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    ids = [f"NCT0000000{i}" for i in range(1, 6)]
    await queue(session_factory, *ids)
    run = await repo.start_backfill(FAR_PAST, max_ids=10)
    assert run is not None and await pending(session_factory) == []
    first_batch = [snapshot(study("NCT01711359"))]
    await repo.save_page(
        run.id, 0, first_batch, next_page_token="2", total_count=None, keep=KeepRule.ALL
    )

    await repo.fail_run(run.id, "source rejected the request")

    assert await reasons(session_factory) == dict.fromkeys(ids, "drift"), (
        "back as drift: fetched again even if tracked by now"
    )


async def test_a_stale_backfill_taken_over_loses_no_ids(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await queue(session_factory, "NCT00000001", "NCT00000002")
    stale = await repo.start_backfill(FAR_PAST, max_ids=1)
    assert stale is not None
    async with session_factory() as session:
        await session.execute(
            update(SyncRun).where(SyncRun.id == stale.id).values(heartbeat_at=FAR_PAST)
        )
        await session.commit()

    new = await repo.start_backfill(datetime.now(UTC) - timedelta(hours=1), max_ids=10)

    assert new is not None
    assert new.query.nct_ids == ("NCT00000001", "NCT00000002")
    taken_over = await repo.get_run(stale.id)
    assert taken_over is not None and taken_over.status == "failed"


async def test_a_backfill_taken_over_by_start_run_also_returns_its_ids(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await queue(session_factory, "NCT00000001")
    stale = await repo.start_backfill(FAR_PAST, max_ids=10)
    assert stale is not None
    async with session_factory() as session:
        await session.execute(
            update(SyncRun).where(SyncRun.id == stale.id).values(heartbeat_at=FAR_PAST)
        )
        await session.commit()

    await repo.start_run("backfill", None, TrialQuery(), datetime.now(UTC) - timedelta(hours=1))

    assert await pending(session_factory) == ["NCT00000001"]


async def test_a_backfill_skips_missing_ids_tracked_meanwhile_but_not_drifted_ones(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await track(repo, session_factory, "NCT01711359")
    await track(repo, session_factory, "NCT00650767")
    await queue(session_factory, "NCT01711359", "NCT00000001")  # missing; 1st tracked
    await queue(session_factory, "NCT00650767", reason="drift")  # tracked, drifted

    run = await repo.start_backfill(FAR_PAST, max_ids=10)

    assert run is not None
    assert run.query.nct_ids == ("NCT00000001", "NCT00650767")
    assert run.total_count == 2
    assert await pending(session_factory) == [], "skipped IDs are dropped"


async def test_a_batch_of_only_tracked_missing_ids_moves_on_to_the_next(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await track(repo, session_factory, "NCT01711359")
    await queue(session_factory, "NCT01711359", "NCT00000002")

    run = await repo.start_backfill(FAR_PAST, max_ids=1)

    assert run is not None and run.query.nct_ids == ("NCT00000002",)


async def test_nothing_to_backfill_when_every_missing_id_is_tracked(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await track(repo, session_factory, "NCT01711359")
    await queue(session_factory, "NCT01711359")

    assert await repo.start_backfill(FAR_PAST, max_ids=10) is None
    assert await pending(session_factory) == []


async def test_drift_wins_over_missing_for_one_id(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, **{RA: 1})
    await follow(session_factory, RA)
    await queue(session_factory, "NCT00000001", reason="drift")
    run_id = await catalog(repo)

    # The catalog finds the same ID untracked: it stays 'drift'.
    await repo.save_catalog_page(
        run_id, 0, [entry("NCT00000001", RA)], next_page_token="t", total_count=1
    )

    assert await reasons(session_factory) == {"NCT00000001": "drift"}


async def test_a_missing_id_found_drifted_later_becomes_drift(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await queue(session_factory, "NCT01711359")  # missing, from an earlier catalog
    await track(repo, session_factory, "NCT01711359")
    run_id = await catalog(repo)

    await repo.save_catalog_page(
        run_id, 0, [entry("NCT01711359", GOUT)], next_page_token="t", total_count=1
    )

    assert await reasons(session_factory) == {"NCT01711359": "drift"}


# Lock order


async def wait_until_blocked(factory: Factory) -> None:
    """Until a backend of this database waits for a row lock."""
    for _ in range(100):
        async with factory() as session:
            waiting = await session.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity"
                    " WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
            )
        if waiting:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("nothing waits for a lock")


async def test_the_swap_locks_every_topic_in_mesh_id_order_first(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    """A follow holds its topics, taken in MeSH ID order. If the swap held a
    later topic while waiting for an earlier one, a bundle follow waiting for
    that later topic would deadlock with it.

    D000002 is inserted first and left out of the catalog, so the swap's
    statements would otherwise lock it (study_count 0) before reaching
    D000001."""
    await add_topics(session_factory, D000002=5)
    await add_topics(session_factory, D000001=5)
    run_id = await catalog(repo)
    async with session_factory() as follower:
        await follower.execute(
            text("SELECT 1 FROM topics WHERE mesh_id = 'D000001' FOR NO KEY UPDATE")
        )
        swap = asyncio.create_task(
            repo.save_catalog_page(
                run_id,
                0,
                [entry("NCT00000001", "D000001")],
                next_page_token=None,
                total_count=1,
            )
        )
        await wait_until_blocked(session_factory)

        # The swap waits for D000001 and holds nothing after it.
        async with session_factory() as other:
            await other.execute(
                text("SELECT 1 FROM topics WHERE mesh_id = 'D000002' FOR NO KEY UPDATE NOWAIT")
            )
            await other.rollback()
        await follower.rollback()

    result = await swap
    assert result.swap is not None
    assert await topics(session_factory) == {
        "D000001": ("Term D000001", 1),
        "D000002": ("Old D000002", 0),
    }


# Backfill attempts and quarantine


async def attempts(factory: Factory) -> dict[str, int]:
    async with factory() as session:
        return dict(
            (await session.execute(select(PendingFetch.nct_id, PendingFetch.attempts))).all()
        )


async def quarantined(factory: Factory) -> list[str]:
    async with factory() as session:
        return list(
            await session.scalars(select(QuarantinedTrial.nct_id).order_by(QuarantinedTrial.nct_id))
        )


async def test_a_failed_backfill_returns_its_ids_with_one_more_attempt(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await queue(session_factory, "NCT00000001", "NCT00000002")

    first = await repo.start_backfill(FAR_PAST, max_ids=10)
    assert first is not None
    await repo.fail_run(first.id, "TrialSourceUnavailable: HTTP 503")
    assert await attempts(session_factory) == {"NCT00000001": 1, "NCT00000002": 1}

    second = await repo.start_backfill(FAR_PAST, max_ids=10)
    assert second is not None
    await repo.fail_run(second.id, "TrialSourceUnavailable: HTTP 503")
    assert await attempts(session_factory) == {"NCT00000001": 2, "NCT00000002": 2}


async def test_ids_of_three_failed_backfills_are_quarantined(
    repo: SqlSyncRepository, session_factory: Factory, caplog: pytest.LogCaptureFixture
) -> None:
    await queue(session_factory, "NCT00000001")
    with caplog.at_level(logging.ERROR, "trialradar.db.sync"):
        for _ in range(3):
            run = await repo.start_backfill(FAR_PAST, max_ids=10)
            assert run is not None
            await repo.fail_run(run.id, "stale again after 3 resumes")

    assert await pending(session_factory) == []
    assert await quarantined(session_factory) == ["NCT00000001"]
    async with session_factory() as session:
        reason = await session.scalar(select(QuarantinedTrial.reason))
    assert reason == "retry_exhausted"
    assert await repo.start_backfill(FAR_PAST, max_ids=10) is None
    (record,) = caplog.records
    assert record.getMessage() == "Trials quarantined: their backfills kept failing"


async def test_a_backfill_skips_quarantined_ids(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    async with session_factory() as session:
        await session.execute(
            insert(QuarantinedTrial).values(nct_id="NCT00000001", reason="data_error", error="x")
        )
        await session.commit()
    await queue(session_factory, "NCT00000001", "NCT00000002")

    run = await repo.start_backfill(FAR_PAST, max_ids=10)

    assert run is not None and run.query.nct_ids == ("NCT00000002",)
    assert await pending(session_factory) == []


async def test_an_id_queued_again_meanwhile_keeps_the_higher_attempt_count(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    """The catalog may queue an ID again while a backfill holds it."""
    await queue(session_factory, "NCT00000001")
    run = await repo.start_backfill(FAR_PAST, max_ids=10)
    assert run is not None
    await queue(session_factory, "NCT00000001")  # the catalog, attempts 0

    await repo.fail_run(run.id, "boom")

    assert await attempts(session_factory) == {"NCT00000001": 1}
    assert await reasons(session_factory) == {"NCT00000001": "drift"}


async def test_exhausted_trials_are_queued_again_after_seven_days_data_errors_never(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    old = datetime.now(UTC) - timedelta(days=7, minutes=1)
    recent = datetime.now(UTC) - timedelta(days=6)
    async with session_factory() as session:
        await session.execute(
            insert(QuarantinedTrial).values(
                [
                    {
                        "nct_id": "NCT00000001",
                        "reason": "retry_exhausted",
                        "error": "x",
                        "last_seen_at": old,
                    },
                    {
                        "nct_id": "NCT00000002",
                        "reason": "retry_exhausted",
                        "error": "x",
                        "last_seen_at": recent,
                    },
                    {
                        "nct_id": "NCT00000003",
                        "reason": "data_error",
                        "error": "x",
                        "last_seen_at": old,
                    },
                ]
            )
        )
        await session.commit()

    assert await repo.requeue_exhausted_trials() == 1

    assert await quarantined(session_factory) == ["NCT00000002", "NCT00000003"]
    assert await attempts(session_factory) == {"NCT00000001": 0}
    assert await reasons(session_factory) == {"NCT00000001": "drift"}
    assert await repo.requeue_exhausted_trials() == 0
