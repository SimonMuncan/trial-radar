"""SqlSyncRepository against Postgres: runs, the page transaction, versions,
topics and the concurrency rules (see db/sync.py)."""

import asyncio
import copy
import json
import logging
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import KeepRule, SyncAlreadyRunning, TrialQuery
from trialradar.db.models import (
    SyncRun,
    SyncRunTrial,
    Topic,
    Trial,
    TrialTopic,
    TrialVersion,
    User,
    UserTopic,
)
from trialradar.db.sync import SqlSyncRepository
from trialradar.domain.versioning import HASH_VERSION, TrialSnapshot, snapshot

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"

RA = "D001172"  # Arthritis, Rheumatoid: NCT01711359, NCT00650767
GOUT = "D006073"
FAR_PAST = datetime(2000, 1, 1, tzinfo=UTC)


def study(nct_id: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((FIXTURES / f"{nct_id}.json").read_text())
    return loaded


def changed(raw: dict[str, Any], enrollment: int) -> dict[str, Any]:
    copied = copy.deepcopy(raw)
    copied["protocolSection"]["designModule"]["enrollmentInfo"]["count"] = enrollment
    return copied


A = snapshot(study("NCT01711359"))
B = snapshot(study("NCT00650767"))
NO_MESH = snapshot(study("NCT07231211"))


@pytest.fixture
async def repo(session_factory: Factory) -> AsyncIterator[SqlSyncRepository]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.execute(
            insert(Topic).values(
                [
                    {"mesh_id": RA, "term": "Arthritis, Rheumatoid"},
                    {"mesh_id": GOUT, "term": "Gout"},
                ]
            )
        )
        await session.commit()
    yield SqlSyncRepository(session_factory)


async def first_load(repo: SqlSyncRepository, topic: str = RA) -> uuid.UUID:
    run = await repo.start_run("first_load", topic, TrialQuery(mesh_id=topic), FAR_PAST)
    return run.id


async def save(
    repo: SqlSyncRepository,
    run_id: uuid.UUID,
    seq: int,
    snaps: list[TrialSnapshot],
    keep: KeepRule = KeepRule.ALL,
    token: str | None = None,
    total: int | None = None,
) -> Any:
    return await repo.save_page(
        run_id, seq, snaps, next_page_token=token, total_count=total, keep=keep
    )


async def versions(factory: Factory, nct_id: str) -> list[int]:
    async with factory() as session:
        rows = await session.scalars(
            select(TrialVersion.version)
            .where(TrialVersion.nct_id == nct_id)
            .order_by(TrialVersion.version)
        )
        return list(rows)


async def trial(factory: Factory, nct_id: str) -> Trial | None:
    async with factory() as session:
        return await session.get(Trial, nct_id)


async def follow(factory: Factory, mesh_id: str) -> None:
    async with factory() as session:
        user_id = await session.scalar(
            insert(User).values(cognito_sub=str(uuid.uuid4())).returning(User.id)
        )
        await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id=mesh_id))
        await session.commit()


# Starting runs


async def test_a_run_starts_with_its_frozen_query_at_page_zero(repo: SqlSyncRepository) -> None:
    query = TrialQuery(since=date(2026, 12, 8))

    run = await repo.start_run("daily", None, query, FAR_PAST)

    assert (run.kind, run.topic_id, run.status) == ("daily", None, "running")
    assert run.query == query
    assert (run.next_page_seq, run.page_token, run.fetched, run.new_versions) == (0, None, 0, 0)
    assert await repo.get_run(run.id) == run


async def test_two_concurrent_starts_of_one_topic_let_exactly_one_win(
    repo: SqlSyncRepository,
) -> None:
    results = await asyncio.gather(first_load(repo), first_load(repo), return_exceptions=True)

    assert sum(isinstance(r, uuid.UUID) for r in results) == 1
    assert sum(isinstance(r, SyncAlreadyRunning) for r in results) == 1


async def test_runs_of_different_topics_and_kinds_run_side_by_side(
    repo: SqlSyncRepository,
) -> None:
    await first_load(repo, RA)
    await first_load(repo, GOUT)
    await repo.start_run("daily", None, TrialQuery(), FAR_PAST)
    await repo.start_run("catalog", None, TrialQuery(), FAR_PAST)

    with pytest.raises(SyncAlreadyRunning):
        await repo.start_run("daily", None, TrialQuery(), FAR_PAST)


async def test_a_stale_run_is_failed_and_taken_over(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    old = await first_load(repo)
    async with session_factory() as session:
        await session.execute(
            update(SyncRun).where(SyncRun.id == old).values(heartbeat_at=FAR_PAST)
        )
        await session.commit()

    new = await repo.start_run(
        "first_load", RA, TrialQuery(mesh_id=RA), datetime.now(UTC) - timedelta(hours=1)
    )

    stale = await repo.get_run(old)
    assert stale is not None and stale.status == "failed"
    assert new.status == "running" and new.id != old
    async with session_factory() as session:
        error = await session.scalar(select(SyncRun.error).where(SyncRun.id == old))
    assert error is not None and error.startswith("stale")


async def test_a_live_run_is_not_taken_over(repo: SqlSyncRepository) -> None:
    await first_load(repo)

    with pytest.raises(SyncAlreadyRunning):
        await repo.start_run(
            "first_load", RA, TrialQuery(mesh_id=RA), datetime.now(UTC) - timedelta(hours=1)
        )


@pytest.mark.parametrize(("kind", "topic"), [("first_load", None), ("daily", RA)])
async def test_kind_and_topic_must_agree(
    repo: SqlSyncRepository, kind: Any, topic: str | None
) -> None:
    with pytest.raises(ValueError):
        await repo.start_run(kind, topic, TrialQuery(), FAR_PAST)


# Pages and versions


async def test_first_page_stores_version_one_and_advances_the_checkpoint(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)

    result = await save(repo, run_id, 0, [A, B], token="next", total=3601)

    assert (result.applied, result.stored, result.new_versions, result.skipped) == (True, 2, 2, 0)
    run = await repo.get_run(run_id)
    assert run is not None
    assert (run.next_page_seq, run.page_token, run.total_count) == (1, "next", 3601)
    assert (run.fetched, run.new_versions) == (2, 2)
    assert run.heartbeat_at >= run.started_at
    stored = await trial(session_factory, A.nct_id)
    assert stored is not None
    assert (stored.current_version, stored.content_hash) == (1, A.content_hash)
    assert stored.hash_version == HASH_VERSION
    assert stored.overall_status == A.facts.overall_status
    assert stored.countries == list(A.facts.countries)
    assert stored.derived == A.derived
    async with session_factory() as session:
        data = await session.scalar(
            select(TrialVersion.data).where(TrialVersion.nct_id == A.nct_id)
        )
        run_of_version = await session.scalar(
            select(TrialVersion.sync_run_id).where(TrialVersion.nct_id == A.nct_id)
        )
        topics = set(
            await session.scalars(select(TrialTopic.mesh_id).where(TrialTopic.nct_id == A.nct_id))
        )
    assert data == A.normalized
    assert run_of_version == run_id
    assert topics == A.topic_ids and RA in topics


async def test_a_later_page_keeps_total_count_from_page_zero(repo: SqlSyncRepository) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="t1", total=2)

    await save(repo, run_id, 1, [B], token=None, total=None)

    run = await repo.get_run(run_id)
    assert run is not None
    assert (run.next_page_seq, run.page_token, run.total_count) == (2, None, 2)


async def test_a_duplicate_page_message_writes_nothing(repo: SqlSyncRepository) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="t1")

    again = await save(repo, run_id, 0, [A, B], token="other")
    ahead = await save(repo, run_id, 5, [B])

    assert not again.applied and not ahead.applied
    run = await repo.get_run(run_id)
    assert run is not None
    assert (run.next_page_seq, run.page_token, run.fetched) == (1, "t1", 1)


async def test_unchanged_content_creates_no_version_but_refreshes_facts(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    loaded = await first_load(repo)
    await save(repo, loaded, 0, [A])
    await repo.finish_run(loaded)
    raw = study(A.nct_id)
    raw["protocolSection"]["statusModule"]["lastUpdatePostDateStruct"] = {"date": "2031-01-02"}
    refreshed = snapshot(raw)
    assert refreshed.content_hash == A.content_hash

    run = await repo.start_run("daily", None, TrialQuery(), FAR_PAST)
    result = await save(repo, run.id, 0, [refreshed])

    assert result.new_versions == 0
    assert await versions(session_factory, A.nct_id) == [1]
    stored = await trial(session_factory, A.nct_id)
    assert stored is not None and stored.last_update_posted == date(2031, 1, 2)


async def test_changed_content_creates_the_next_version(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="t")
    v2 = snapshot(changed(study(A.nct_id), 999))
    v3 = snapshot(changed(study(A.nct_id), 1000))

    await save(repo, run_id, 1, [v2], token="t")
    await save(repo, run_id, 2, [v3])

    assert await versions(session_factory, A.nct_id) == [1, 2, 3]
    stored = await trial(session_factory, A.nct_id)
    assert stored is not None
    assert (stored.current_version, stored.content_hash) == (3, v3.content_hash)


async def test_one_trial_twice_in_a_page_counts_once(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    result = await save(repo, await first_load(repo), 0, [A, A])

    assert (result.stored, result.new_versions) == (1, 1)
    assert await versions(session_factory, A.nct_id) == [1]


async def test_an_old_hash_version_is_recomputed_and_persisted_without_a_new_version(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="t")
    async with session_factory() as session:
        await session.execute(
            update(Trial)
            .where(Trial.nct_id == A.nct_id)
            .values(hash_version=HASH_VERSION - 1, content_hash="hashed-by-older-rules")
        )
        await session.commit()

    result = await save(repo, run_id, 1, [A])

    assert result.new_versions == 0
    assert await versions(session_factory, A.nct_id) == [1]
    stored = await trial(session_factory, A.nct_id)
    assert stored is not None
    # The trial now carries the hash under the current rules, so the next
    # fetch compares directly, without recomputing.
    assert (stored.hash_version, stored.content_hash) == (HASH_VERSION, A.content_hash)


async def test_trial_topics_follow_the_latest_derived_section(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="t")
    raw = study(A.nct_id)
    raw["derivedSection"]["conditionBrowseModule"] = {
        "meshes": [{"id": GOUT, "term": "Gout"}],
        "ancestors": [],
    }

    await save(repo, run_id, 1, [snapshot(raw)])

    async with session_factory() as session:
        topics = set(
            await session.scalars(select(TrialTopic.mesh_id).where(TrialTopic.nct_id == A.nct_id))
        )
    assert topics == {GOUT}
    assert await versions(session_factory, A.nct_id) == [1], "MeSH is not hashed"


# Keep rule of the daily run


async def test_daily_keeps_followed_or_tracked_trials_only(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    tracked_run = await first_load(repo, GOUT)
    await save(repo, tracked_run, 0, [B])  # B is tracked from now on
    await repo.finish_run(tracked_run)
    await follow(session_factory, RA)
    daily = await repo.start_run("daily", None, TrialQuery(), FAR_PAST)

    result = await save(repo, daily.id, 0, [A, B, NO_MESH], keep=KeepRule.FOLLOWED_OR_TRACKED)

    assert (result.stored, result.skipped) == (2, 1)
    assert await trial(session_factory, A.nct_id) is not None, "maps to followed RA"
    assert await trial(session_factory, NO_MESH.nct_id) is None, "untracked, no topic"
    run = await repo.get_run(daily.id)
    assert run is not None and run.fetched == 3


async def test_daily_skips_everything_when_nothing_is_followed_or_tracked(
    repo: SqlSyncRepository,
) -> None:
    daily = await repo.start_run("daily", None, TrialQuery(), FAR_PAST)

    result = await save(repo, daily.id, 0, [A, B], keep=KeepRule.FOLLOWED_OR_TRACKED)

    assert (result.applied, result.stored, result.skipped) == (True, 0, 2)


# Concurrency


async def test_two_deliveries_of_the_same_page_apply_once(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)

    results = await asyncio.gather(
        save(repo, run_id, 0, [A, B], token="t"), save(repo, run_id, 0, [A, B], token="t")
    )

    assert sorted(r.applied for r in results) == [False, True]
    assert await versions(session_factory, A.nct_id) == [1]
    run = await repo.get_run(run_id)
    assert run is not None and (run.next_page_seq, run.fetched) == (1, 2)


async def test_a_trial_inserted_by_another_run_meanwhile_gets_one_version(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    """Run 2 inserts the trial but has not committed when run 1 saves it: run 1
    waits on the insert conflict, then compares hashes, so the trial ends up
    with a single version 1 written by run 2."""
    run_1 = await first_load(repo, RA)
    run_2 = await first_load(repo, GOUT)

    async with session_factory() as other:
        await other.execute(
            insert(Trial).values(
                nct_id=A.nct_id,
                current_version=1,
                content_hash=A.content_hash,
                hash_version=HASH_VERSION,
                overall_status=A.facts.overall_status,
            )
        )
        await other.execute(
            insert(TrialVersion).values(
                nct_id=A.nct_id,
                version=1,
                content_hash=A.content_hash,
                data=A.normalized,
                sync_run_id=run_2,
            )
        )
        saving = asyncio.create_task(save(repo, run_1, 0, [A]))
        await asyncio.sleep(0.3)
        assert not saving.done(), "run 1 must wait for run 2's uncommitted insert"
        await other.commit()

    result = await asyncio.wait_for(saving, timeout=5)

    assert result.applied and result.new_versions == 0
    assert await versions(session_factory, A.nct_id) == [1]


async def test_a_trial_locked_by_another_run_is_compared_after_its_commit(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    """Run 2 holds the trial row and writes version 2; run 1, saving the same new
    content, waits for the lock and then sees version 2: no version 3."""
    seed_run = await first_load(repo, GOUT)
    await save(repo, seed_run, 0, [A])
    await repo.finish_run(seed_run)
    v2 = snapshot(changed(study(A.nct_id), 4242))
    run_1 = await first_load(repo, RA)

    async with session_factory() as other:
        await other.execute(select(Trial).where(Trial.nct_id == A.nct_id).with_for_update())
        await other.execute(
            update(Trial)
            .where(Trial.nct_id == A.nct_id)
            .values(current_version=2, content_hash=v2.content_hash)
        )
        await other.execute(
            insert(TrialVersion).values(
                nct_id=A.nct_id, version=2, content_hash=v2.content_hash, data=v2.normalized
            )
        )
        saving = asyncio.create_task(save(repo, run_1, 0, [v2]))
        await asyncio.sleep(0.3)
        assert not saving.done(), "run 1 must wait for the row lock"
        await other.commit()

    result = await asyncio.wait_for(saving, timeout=5)

    assert result.new_versions == 0
    assert await versions(session_factory, A.nct_id) == [1, 2]


# Restart, finish, fail


async def test_restart_after_an_invalid_token_moves_to_a_fresh_first_page(
    repo: SqlSyncRepository,
) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="expired")

    assert not await repo.restart_run(run_id, 0), "not at page 0 any more"
    assert await repo.restart_run(run_id, 1)

    run = await repo.get_run(run_id)
    assert run is not None
    assert (run.next_page_seq, run.page_token) == (2, None)


async def test_finishing_a_first_load_marks_its_topic_loaded(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)

    assert await repo.finish_run(run_id) is not None
    assert await repo.finish_run(run_id) is None, "only a running run finishes"

    run = await repo.get_run(run_id)
    async with session_factory() as session:
        loaded_at = await session.scalar(select(Topic.loaded_at).where(Topic.mesh_id == RA))
    assert run is not None and run.status == "succeeded"
    assert loaded_at == run.started_at
    assert not (await save(repo, run_id, 1, [A])).applied, "a finished run takes no pages"


async def test_failing_a_run_at_a_page_needs_the_run_at_that_page(
    repo: SqlSyncRepository,
) -> None:
    run_id = await first_load(repo)

    assert not await repo.fail_run(run_id, "poison", at_page=1)
    assert await repo.fail_run(run_id, "poison", at_page=0)

    run = await repo.get_run(run_id)
    assert run is not None and run.status == "failed"


async def test_a_failed_run_keeps_its_error_and_frees_the_slot(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)

    assert await repo.fail_run(run_id, "total_count 30000 exceeds max 25000")
    assert not await repo.fail_run(run_id, "again")

    async with session_factory() as session:
        error = await session.scalar(select(SyncRun.error).where(SyncRun.id == run_id))
        loaded_at = await session.scalar(select(Topic.loaded_at).where(Topic.mesh_id == RA))
    assert error == "total_count 30000 exceeds max 25000"
    assert loaded_at is None
    await first_load(repo)  # the slot is free again


# Planning queries


async def test_daily_watermark_prefers_the_last_daily_run(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    assert await repo.daily_watermark() is None

    async def finished(kind: str, topic: str | None, started: datetime) -> None:
        async with session_factory() as session:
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

    await finished("first_load", RA, datetime(2026, 12, 5, tzinfo=UTC))
    await finished("first_load", GOUT, datetime(2026, 12, 3, tzinfo=UTC))
    assert await repo.daily_watermark() == datetime(2026, 12, 3, tzinfo=UTC)

    await finished("daily", None, datetime(2026, 12, 8, tzinfo=UTC))
    await finished("daily", None, datetime(2026, 12, 9, tzinfo=UTC))
    assert await repo.daily_watermark() == datetime(2026, 12, 9, tzinfo=UTC)


async def test_topics_to_load_are_followed_unloaded_and_not_running(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    assert await repo.topics_to_load() == []
    await follow(session_factory, RA)
    await follow(session_factory, GOUT)
    assert await repo.topics_to_load() == [RA, GOUT]  # sorted by MeSH id

    await first_load(repo, GOUT)  # running
    ra_run = await first_load(repo, RA)
    await repo.finish_run(ra_run)  # loaded

    assert await repo.topics_to_load() == []


async def test_stale_runs_are_claimed_once_by_moving_their_heartbeat(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    fresh = await first_load(repo, RA)
    old = await first_load(repo, GOUT)
    async with session_factory() as session:
        await session.execute(
            update(SyncRun).where(SyncRun.id == old).values(heartbeat_at=FAR_PAST)
        )
        await session.commit()

    cutoff = datetime.now(UTC) - timedelta(hours=1)

    stale = (await repo.claim_stale_runs(cutoff)).resumed

    assert [run.id for run in stale] == [old]
    assert fresh not in {run.id for run in stale}
    assert stale[0].heartbeat_at > cutoff, "claimed: heartbeat moved to now"
    assert stale[0].resumes == 1
    again = await repo.claim_stale_runs(cutoff)
    assert (again.resumed, again.failed) == ([], []), "a second planner finds nothing"
    with pytest.raises(SyncAlreadyRunning):
        await repo.start_run("first_load", GOUT, TrialQuery(mesh_id=GOUT), cutoff)
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(SyncRun)) == 2


async def test_the_last_page_finishes_the_run_in_its_transaction(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A], token="t1", total=2)

    last = await save(repo, run_id, 1, [B], token=None)

    assert last.applied and last.finished is not None
    run = await repo.get_run(run_id)
    assert run is not None and run.status == "succeeded"
    assert last.finished.run == run
    async with session_factory() as session:
        loaded_at = await session.scalar(select(Topic.loaded_at).where(Topic.mesh_id == RA))
    assert loaded_at == run.started_at
    assert (await save(repo, run_id, 1, [B])).finished is None, "redelivery: nothing"


async def test_a_middle_page_does_not_finish_the_run(repo: SqlSyncRepository) -> None:
    run_id = await first_load(repo)

    result = await save(repo, run_id, 0, [A], token="t1")

    assert result.finished is None
    run = await repo.get_run(run_id)
    assert run is not None and run.status == "running"


# Distinct trials per run (sync_run_trials)


async def seen_rows(factory: Factory, run_id: uuid.UUID) -> int:
    async with factory() as session:
        count = await session.scalar(select(func.count()).where(SyncRunTrial.sync_run_id == run_id))
        return count or 0


async def test_finish_counts_distinct_trials_across_restart_and_repeats(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo)
    await save(repo, run_id, 0, [A, B], token="t1", total=3)
    assert await repo.restart_run(run_id, 1)  # invalid token: start over
    await save(repo, run_id, 2, [A, A, B], token="t2", total=3)  # page 0 again, A twice
    await save(repo, run_id, 2, [A, NO_MESH])  # duplicate delivery: not applied
    last = await save(repo, run_id, 3, [B])  # B moved to a later page

    finished = last.finished

    assert finished is not None
    assert finished.distinct_trials == 2
    assert finished.run.total_count == 3
    assert finished.run.fetched == 6, "fetched stays the raw count of page items"
    assert await seen_rows(session_factory, run_id) == 0, "deleted when the run ends"


async def test_skipped_trials_count_as_seen(repo: SqlSyncRepository) -> None:
    daily = await repo.start_run("daily", None, TrialQuery(), FAR_PAST)
    last = await save(repo, daily.id, 0, [A, B], keep=KeepRule.FOLLOWED_OR_TRACKED, total=2)

    assert last.finished is not None and last.finished.distinct_trials == 2


async def test_a_failed_or_taken_over_run_forgets_its_trials(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    failed = await first_load(repo, RA)
    await save(repo, failed, 0, [A], token="t")
    stale = await first_load(repo, GOUT)
    await save(repo, stale, 0, [B], token="t")
    async with session_factory() as session:
        await session.execute(
            update(SyncRun).where(SyncRun.id == stale).values(heartbeat_at=FAR_PAST)
        )
        await session.commit()

    await repo.fail_run(failed, "boom")
    await repo.start_run(
        "first_load", GOUT, TrialQuery(mesh_id=GOUT), datetime.now(UTC) - timedelta(hours=1)
    )

    assert await seen_rows(session_factory, failed) == 0
    assert await seen_rows(session_factory, stale) == 0


# Giving up


async def age(factory: Factory, run_id: uuid.UUID) -> None:
    """The run's page timed out again: no heartbeat since long ago."""
    async with factory() as session:
        await session.execute(
            update(SyncRun).where(SyncRun.id == run_id).values(heartbeat_at=FAR_PAST)
        )
        await session.commit()


async def load_failures(factory: Factory, mesh_id: str) -> int:
    async with factory() as session:
        return (
            await session.scalar(select(Topic.load_failures).where(Topic.mesh_id == mesh_id)) or 0
        )


async def test_a_stale_run_resumed_three_times_is_failed_the_fourth_time(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    run_id = await first_load(repo, RA)
    cutoff = datetime.now(UTC) - timedelta(hours=1)

    claims = []
    for _ in range(4):
        await age(session_factory, run_id)
        claims.append(await repo.claim_stale_runs(cutoff))

    assert [len(c.resumed) for c in claims] == [1, 1, 1, 0]
    assert [r.resumes for c in claims[:3] for r in c.resumed] == [1, 2, 3]
    assert [r.id for r in claims[3].failed] == [run_id]
    run = await repo.get_run(run_id)
    assert run is not None and run.status == "failed"
    async with session_factory() as session:
        error = await session.scalar(select(SyncRun.error).where(SyncRun.id == run_id))
    assert error is not None and error.startswith("stale again after 3 resumes")
    assert await load_failures(session_factory, RA) == 1, "a failed first load counts"


async def failed_ago(factory: Factory, mesh_id: str, ago: timedelta) -> None:
    async with factory() as session:
        await session.execute(
            update(Topic)
            .where(Topic.mesh_id == mesh_id)
            .values(last_load_failed_at=func.now() - ago)
        )
        await session.commit()


async def test_a_topic_whose_first_load_failed_three_times_backs_off_for_a_day(
    repo: SqlSyncRepository, session_factory: Factory, caplog: pytest.LogCaptureFixture
) -> None:
    await follow(session_factory, RA)

    with caplog.at_level(logging.ERROR, "trialradar.db.sync"):
        for attempt in range(1, 4):
            assert await repo.topics_to_load() == [RA], f"planned before failure {attempt}"
            assert await repo.fail_run(await first_load(repo, RA), "HTTP 400: broken")

    assert await load_failures(session_factory, RA) == 3
    assert await repo.topics_to_load() == [], "backed off"
    await failed_ago(session_factory, RA, timedelta(hours=23))
    assert await repo.topics_to_load() == []
    await failed_ago(session_factory, RA, timedelta(days=1, minutes=1))
    assert await repo.topics_to_load() == [RA], "a transient outage recovers on its own"
    (record,) = caplog.records
    assert record.getMessage() == "Topic load backed off: its first load failed too often in a row"
    assert record.mesh_id == RA  # type: ignore[attr-defined]


async def test_the_backoff_doubles_and_is_capped_at_seven_days(
    repo: SqlSyncRepository, session_factory: Factory, caplog: pytest.LogCaptureFixture
) -> None:
    await follow(session_factory, RA)
    with caplog.at_level(logging.ERROR, "trialradar.db.sync"):
        for _ in range(4):
            assert await repo.fail_run(await first_load(repo, RA), "boom")
    assert len(caplog.records) == 1, "logged once, when the backoff starts"

    # 4 failures: 2 days.
    await failed_ago(session_factory, RA, timedelta(days=1, hours=23))
    assert await repo.topics_to_load() == []
    await failed_ago(session_factory, RA, timedelta(days=2, minutes=1))
    assert await repo.topics_to_load() == [RA]

    # Many failures: never more than 7 days, and no interval overflow.
    async with session_factory() as session:
        await session.execute(update(Topic).values(load_failures=500))
        await session.commit()
    await failed_ago(session_factory, RA, timedelta(days=6, hours=23))
    assert await repo.topics_to_load() == []
    await failed_ago(session_factory, RA, timedelta(days=7, minutes=1))
    assert await repo.topics_to_load() == [RA]


async def test_a_successful_first_load_resets_the_failures(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    assert await repo.fail_run(await first_load(repo, RA), "boom")
    assert await repo.fail_run(await first_load(repo, RA), "boom")

    await repo.finish_run(await first_load(repo, RA))

    assert await load_failures(session_factory, RA) == 0
    async with session_factory() as session:
        failed_at = await session.scalar(select(Topic.last_load_failed_at))
    assert failed_at is None


# Daily fallback and reloads


async def test_a_reload_request_plans_a_loaded_topic_again(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await follow(session_factory, RA)
    await repo.finish_run(await first_load(repo, RA))
    assert await repo.topics_to_load() == []

    async with session_factory() as session:
        await session.execute(update(Topic).values(reload_requested_at=func.now()))
        await session.commit()
    assert await repo.topics_to_load() == [RA]

    await repo.finish_run(await first_load(repo, RA))
    assert await repo.topics_to_load() == [], "a load after the request satisfies it"


async def test_the_daily_fallback_requests_reloads_and_moves_the_watermark(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    await follow(session_factory, RA)
    await repo.finish_run(await first_load(repo, RA))
    daily = await repo.start_run("daily", None, TrialQuery(since=date(2026, 9, 1)), FAR_PAST)

    topics = await repo.fall_back_to_reloads(daily.id, 90_000)

    assert topics == 1
    async with session_factory() as session:
        row = await session.get(SyncRun, daily.id)
        ra = await session.get(Topic, RA)
    assert row is not None and (row.status, row.fallback, row.total_count) == (
        "succeeded",
        True,
        90_000,
    )
    assert ra is not None and ra.loaded_at is not None, "the overview keeps working"
    assert ra.reload_requested_at is not None and ra.reload_requested_at > ra.loaded_at
    assert await repo.daily_watermark() == row.started_at
    assert await repo.topics_to_load() == [RA]
    assert await repo.fall_back_to_reloads(daily.id, 90_000) is None, "only once"


async def test_only_a_daily_run_at_page_zero_falls_back(repo: SqlSyncRepository) -> None:
    load = await first_load(repo, RA)
    daily = await repo.start_run("daily", None, TrialQuery(since=date(2026, 9, 1)), FAR_PAST)
    await save(repo, daily.id, 0, [A], token="t1", total=2)

    assert await repo.fall_back_to_reloads(load, 90_000) is None
    assert await repo.fall_back_to_reloads(daily.id, 90_000) is None
