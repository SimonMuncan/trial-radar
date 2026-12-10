"""SyncRepository on PostgreSQL: sync runs, trials, versions and topics.

Every method is one transaction (its own session). The page transaction is the
heart of ingestion; its rules:

1. Lock the run row first, and only if it is running and at this page
   (`SELECT ... FOR UPDATE`). A duplicate or stale message finds no row and
   writes nothing. Two deliveries of the same page are serialized here.
2. Lock the page's existing trial rows, sorted by NCT ID. Every writer takes
   locks in the same order (run, then trials by NCT ID), so two runs that
   share trials wait for each other instead of deadlocking.
3. New trials are inserted with `ON CONFLICT DO NOTHING`. If another run
   inserted the same trial meanwhile, this insert waits for it, finds the
   conflict, and the trial is re-read under lock and compared like any other.
   So a trial gets exactly one version 1, whoever sees it first.
4. A version is created only when the content hash changes. A stored hash
   from another HASH_VERSION is re-computed from the stored document first
   (see domain.versioning), so a rules change never fakes a new version.
5. Every trial of the page, stored or skipped, is recorded in
   sync_run_trials (ON CONFLICT DO NOTHING), so the run knows exactly how many
   distinct trials it saw; finish_run compares that with the API's total_count.
6. Checkpoint, counters and heartbeat are updated in the same transaction:
   either the whole page is stored and the run moves on, or nothing happens.

`updated_at` columns are maintained by a database trigger; never set here.
"""

import uuid
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import and_, delete, func, insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import (
    FinishedRun,
    KeepRule,
    RunKind,
    SavePageResult,
    SyncAlreadyRunning,
    SyncRun,
    TrialQuery,
)
from trialradar.db.models import SyncRun as SyncRunRow
from trialradar.db.models import (
    SyncRunTrial,
    Topic,
    Trial,
    TrialTopic,
    TrialVersion,
    followed_topics,
)
from trialradar.domain.versioning import (
    HASH_VERSION,
    TrialSnapshot,
    content_hash,
    decide_version,
    normalize,
)

ONE_RUNNING_INDEXES = ("uq_sync_runs_topic_id_running", "uq_sync_runs_kind_running_global")


def _to_run(row: SyncRunRow) -> SyncRun:
    return SyncRun(
        id=row.id,
        kind=row.kind,  # type: ignore[arg-type]  # guarded by ck_sync_runs_kind
        topic_id=row.topic_id,
        status=row.status,  # type: ignore[arg-type]  # guarded by ck_sync_runs_status
        query=TrialQuery.from_json(row.query),
        started_at=row.started_at,
        heartbeat_at=row.heartbeat_at,
        next_page_seq=row.next_page_seq,
        page_token=row.page_token,
        total_count=row.total_count,
        fetched=row.fetched,
        new_versions=row.new_versions,
    )


def _same_slot(kind: RunKind, topic_id: str | None) -> Any:
    """The rows that compete for the one-running slot of this run."""
    if topic_id is not None:
        return SyncRunRow.topic_id == topic_id
    return and_(SyncRunRow.kind == kind, SyncRunRow.topic_id.is_(None))


def _unique_by_nct_id(snapshots: Iterable[TrialSnapshot]) -> list[TrialSnapshot]:
    """One snapshot per trial (the last wins), sorted by NCT ID: the lock order."""
    by_id = {snap.nct_id: snap for snap in snapshots}
    return [by_id[nct_id] for nct_id in sorted(by_id)]


def _trial_values(snap: TrialSnapshot) -> dict[str, Any]:
    """Columns refreshed on every fetch, whether or not the content changed."""
    return {
        "content_hash": snap.content_hash,
        "hash_version": HASH_VERSION,
        "derived": snap.derived,
        "last_update_posted": snap.facts.last_update_posted,
        "overall_status": snap.facts.overall_status,
        "phases": list(snap.facts.phases),
        "countries": list(snap.facts.countries),
    }


class SqlSyncRepository:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = session_factory

    # Runs

    async def start_run(
        self, kind: RunKind, topic_id: str | None, query: TrialQuery, stale_before: datetime
    ) -> SyncRun:
        if (kind == "first_load") != (topic_id is not None):
            raise ValueError("a first load needs a topic; global runs have none")
        async with self._sessions() as session, session.begin():
            taken_over = await session.scalars(
                update(SyncRunRow)
                .where(
                    _same_slot(kind, topic_id),
                    SyncRunRow.status == "running",
                    SyncRunRow.heartbeat_at < stale_before,
                )
                .values(
                    status="failed",
                    finished_at=func.now(),
                    error="stale: no heartbeat, taken over by a new run",
                )
                .returning(SyncRunRow.id)
            )
            for stale_id in list(taken_over):
                await self._forget_seen(session, stale_id)
            try:
                async with session.begin_nested():
                    row = await session.scalar(
                        insert(SyncRunRow)
                        .values(kind=kind, topic_id=topic_id, query=query.to_json())
                        .returning(SyncRunRow)
                    )
            except IntegrityError as exc:
                if any(name in str(exc.orig) for name in ONE_RUNNING_INDEXES):
                    raise SyncAlreadyRunning(kind if topic_id is None else topic_id) from exc
                raise
            assert row is not None
            return _to_run(row)

    async def get_run(self, run_id: uuid.UUID) -> SyncRun | None:
        async with self._sessions() as session:
            row = await session.get(SyncRunRow, run_id)
            return _to_run(row) if row else None

    async def restart_run(self, run_id: uuid.UUID, page_seq: int) -> bool:
        async with self._sessions() as session, session.begin():
            result = await session.execute(
                update(SyncRunRow)
                .where(
                    SyncRunRow.id == run_id,
                    SyncRunRow.status == "running",
                    SyncRunRow.next_page_seq == page_seq,
                )
                .values(
                    next_page_seq=SyncRunRow.next_page_seq + 1,
                    page_token=None,
                    heartbeat_at=func.now(),
                )
            )
            return result.rowcount == 1  # type: ignore[attr-defined, no-any-return]

    async def finish_run(self, run_id: uuid.UUID) -> FinishedRun | None:
        async with self._sessions() as session, session.begin():
            return await self._finish(session, run_id)

    async def fail_run(self, run_id: uuid.UUID, error: str) -> bool:
        async with self._sessions() as session, session.begin():
            result = await session.execute(
                update(SyncRunRow)
                .where(SyncRunRow.id == run_id, SyncRunRow.status == "running")
                .values(status="failed", finished_at=func.now(), error=error[:2000])
            )
            if result.rowcount != 1:  # type: ignore[attr-defined]
                return False
            await self._forget_seen(session, run_id)
            return True

    async def daily_watermark(self) -> datetime | None:
        async with self._sessions() as session:
            last_daily = await session.scalar(
                select(func.max(SyncRunRow.started_at)).where(
                    SyncRunRow.kind == "daily", SyncRunRow.status == "succeeded"
                )
            )
            if last_daily is not None:
                return last_daily
            return await session.scalar(
                select(func.min(SyncRunRow.started_at)).where(
                    SyncRunRow.kind == "first_load", SyncRunRow.status == "succeeded"
                )
            )

    async def followed_topic_ids(self) -> frozenset[str]:
        async with self._sessions() as session:
            return await self._followed(session)

    async def topics_to_load(self) -> list[str]:
        running = select(SyncRunRow.topic_id).where(
            SyncRunRow.status == "running", SyncRunRow.topic_id.is_not(None)
        )
        async with self._sessions() as session:
            rows = await session.scalars(
                select(Topic.mesh_id)
                .where(
                    Topic.loaded_at.is_(None),
                    Topic.mesh_id.in_(select(followed_topics.c.mesh_id)),
                    Topic.mesh_id.not_in(running),
                )
                .order_by(Topic.mesh_id)
            )
            return list(rows)

    async def claim_stale_runs(self, stale_before: datetime) -> list[SyncRun]:
        async with self._sessions() as session, session.begin():
            rows = await session.scalars(
                update(SyncRunRow)
                .where(SyncRunRow.status == "running", SyncRunRow.heartbeat_at < stale_before)
                .values(heartbeat_at=func.now())
                .returning(SyncRunRow)
            )
            return sorted((_to_run(row) for row in rows), key=lambda run: run.started_at)

    # Pages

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
        async with self._sessions() as session, session.begin():
            run = await session.scalar(
                select(SyncRunRow)
                .where(
                    SyncRunRow.id == run_id,
                    SyncRunRow.status == "running",
                    SyncRunRow.next_page_seq == page_seq,
                )
                .with_for_update()
            )
            if run is None:
                return SavePageResult(applied=False)

            unique = _unique_by_nct_id(snapshots)
            if unique:
                await session.execute(
                    pg_insert(SyncRunTrial)
                    .values([{"sync_run_id": run_id, "nct_id": s.nct_id} for s in unique])
                    .on_conflict_do_nothing()
                )
            stored, new_versions, skipped = await self._store_trials(session, run_id, unique, keep)

            values: dict[str, Any] = {
                "next_page_seq": SyncRunRow.next_page_seq + 1,
                "page_token": next_page_token,
                "heartbeat_at": func.now(),
                "fetched": SyncRunRow.fetched + len(snapshots),
                "new_versions": SyncRunRow.new_versions + new_versions,
            }
            if total_count is not None:
                values["total_count"] = total_count
            await session.execute(
                update(SyncRunRow).where(SyncRunRow.id == run_id).values(**values)
            )
            finished = None
            if next_page_token is None:
                finished = await self._finish(session, run_id)
            return SavePageResult(
                applied=True,
                stored=stored,
                new_versions=new_versions,
                skipped=skipped,
                finished=finished,
            )

    async def _finish(self, session: AsyncSession, run_id: uuid.UUID) -> FinishedRun | None:
        row = await session.scalar(
            update(SyncRunRow)
            .where(SyncRunRow.id == run_id, SyncRunRow.status == "running")
            .values(status="succeeded", finished_at=func.now())
            .returning(SyncRunRow)
            .execution_options(populate_existing=True)
        )
        if row is None:
            return None
        if row.kind == "first_load":
            await session.execute(
                update(Topic).where(Topic.mesh_id == row.topic_id).values(loaded_at=row.started_at)
            )
        seen = await session.scalar(select(func.count()).where(SyncRunTrial.sync_run_id == run_id))
        await self._forget_seen(session, run_id)
        return FinishedRun(run=_to_run(row), distinct_trials=seen or 0)

    async def _forget_seen(self, session: AsyncSession, run_id: uuid.UUID) -> None:
        await session.execute(delete(SyncRunTrial).where(SyncRunTrial.sync_run_id == run_id))

    async def _followed(self, session: AsyncSession) -> frozenset[str]:
        return frozenset(await session.scalars(select(followed_topics.c.mesh_id).distinct()))

    async def _lock_trials(self, session: AsyncSession, nct_ids: Sequence[str]) -> dict[str, Trial]:
        if not nct_ids:
            return {}
        rows = await session.scalars(
            select(Trial)
            .where(Trial.nct_id.in_(nct_ids))
            .order_by(Trial.nct_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return {row.nct_id: row for row in rows}

    async def _store_trials(
        self,
        session: AsyncSession,
        run_id: uuid.UUID,
        snapshots: list[TrialSnapshot],
        keep: KeepRule,
    ) -> tuple[int, int, int]:
        """Returns (stored, new_versions, skipped)."""
        existing = await self._lock_trials(session, [s.nct_id for s in snapshots])

        followed: frozenset[str] = frozenset()
        if keep is KeepRule.FOLLOWED_OR_TRACKED:
            followed = await self._followed(session)

        kept: list[TrialSnapshot] = []
        for snap in snapshots:
            if keep is KeepRule.ALL or snap.nct_id in existing or snap.topic_ids & followed:
                kept.append(snap)
        skipped = len(snapshots) - len(kept)

        # New trials: insert as version 1. A conflict means another run inserted
        # it meanwhile (we waited for its commit); re-read it under lock below.
        inserted: set[str] = set()
        new = [snap for snap in kept if snap.nct_id not in existing]
        if new:
            rows = await session.scalars(
                pg_insert(Trial)
                .values(
                    [{"nct_id": s.nct_id, "current_version": 1, **_trial_values(s)} for s in new]
                )
                .on_conflict_do_nothing(index_elements=[Trial.nct_id])
                .returning(Trial.nct_id)
            )
            inserted = set(rows)
            await self._insert_versions(
                session, run_id, [(s, 1) for s in new if s.nct_id in inserted]
            )
            raced = [s.nct_id for s in new if s.nct_id not in inserted]
            existing.update(await self._lock_trials(session, raced))

        # Existing trials: refresh facts always, version only on a content change.
        versions: list[tuple[TrialSnapshot, int]] = []
        for snap in kept:
            if snap.nct_id in inserted:
                continue
            trial = existing[snap.nct_id]
            current_hash = await self._comparable_hash(session, trial)
            next_version = decide_version(current_hash, trial.current_version, snap.content_hash)
            values = _trial_values(snap)
            if next_version is not None:
                values["current_version"] = next_version
                versions.append((snap, next_version))
            await session.execute(update(Trial).where(Trial.nct_id == snap.nct_id).values(**values))
        await self._insert_versions(session, run_id, versions)

        await self._replace_topics(session, kept)
        return len(kept), len(inserted) + len(versions), skipped

    async def _comparable_hash(self, session: AsyncSession, trial: Trial) -> str:
        """The stored hash under the current HASH_VERSION: re-computed from the
        stored document when it was hashed by other rules."""
        if trial.hash_version == HASH_VERSION:
            return trial.content_hash
        document = await session.scalar(
            select(TrialVersion.data).where(
                TrialVersion.nct_id == trial.nct_id,
                TrialVersion.version == trial.current_version,
            )
        )
        if document is None:
            return trial.content_hash
        return content_hash(normalize(document))

    async def _insert_versions(
        self,
        session: AsyncSession,
        run_id: uuid.UUID,
        versions: Sequence[tuple[TrialSnapshot, int]],
    ) -> None:
        if not versions:
            return
        await session.execute(
            insert(TrialVersion).values(
                [
                    {
                        "nct_id": snap.nct_id,
                        "version": version,
                        "content_hash": snap.content_hash,
                        "data": snap.normalized,
                        "sync_run_id": run_id,
                    }
                    for snap, version in versions
                ]
            )
        )

    async def _replace_topics(
        self, session: AsyncSession, snapshots: Sequence[TrialSnapshot]
    ) -> None:
        """trial_topics follows the latest derivedSection of each stored trial."""
        if not snapshots:
            return
        await session.execute(
            delete(TrialTopic).where(TrialTopic.nct_id.in_([s.nct_id for s in snapshots]))
        )
        pairs = [
            {"nct_id": snap.nct_id, "mesh_id": mesh_id}
            for snap in snapshots
            for mesh_id in sorted(snap.topic_ids)
        ]
        if pairs:
            await session.execute(insert(TrialTopic).values(pairs))
