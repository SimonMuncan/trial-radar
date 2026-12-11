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

Catalog pages (save_catalog_page) take the same run lock but never write
trials or trial_topics: save_page is their only writer. A catalog page counts
each study once per run (the first time sync_run_trials sees it) into
catalog_topics, and queues into pending_fetch the trials to fetch by NCT ID:
untracked ones mapping to a followed topic, and tracked ones whose stored
topics differ (plain reads, no locks; a false drift costs one extra fetch).
Its last page swaps the counts into topics. A backfill run drains
pending_fetch into its frozen query; if it fails or is taken over, all its IDs
go back.

Poison trials: a page is stored with one statement per table. If that raises
a data or integrity error (one malformed trial fails the whole statement), the
page's savepoint is rolled back and it is stored again trial by trial, each in
its own savepoint; a trial that still fails goes to quarantined_trials and the
rest of the page is stored. Quarantined trials are skipped by later pages and
backfills until released. Other errors (connection, timeouts) fail the page.

Giving up (sync_max_attempts, default 3), never for good on a transient cause:
a stale run already resumed that many times is failed; a topic whose first
load failed that many times in a row backs off (loaded again 1, 2, 4, ... days
after its last failure, at most sync_max_backoff_days); an NCT ID held by that
many failed backfills is quarantined as 'retry_exhausted' and queued again by
the plan after sync_max_backoff_days. Only 'data_error' trials (the database
refused them) wait for a manual release.

Every statement has a fixed number of bind parameters, however large the page:
lists go in as one array (`= ANY(:ids)`, `unnest(:a, :b)`) and rows with
array or JSON columns as one JSON document (`jsonb_to_recordset`). asyncpg
refuses more than 32,767 parameters, and a page of 1,000 trials has ~12,000
trial-topic links on average (one trial maps to up to ~400 topics).

`updated_at` columns are maintained by a database trigger; never set here.
"""

import logging
import uuid
from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import (
    Date,
    DateTime,
    Double,
    Integer,
    Interval,
    Text,
    and_,
    any_,
    case,
    cast,
    column,
    delete,
    exists,
    func,
    insert,
    literal,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DataError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import (
    CatalogPageResult,
    CatalogSwap,
    FinishedRun,
    KeepRule,
    RunKind,
    SavePageResult,
    StaleRuns,
    SyncAlreadyRunning,
    SyncRun,
    TrialQuery,
)
from trialradar.db.models import (
    CatalogTopic,
    PendingFetch,
    QuarantinedTrial,
    SyncRunTrial,
    Topic,
    Trial,
    TrialTopic,
    TrialVersion,
    followed_topics,
)
from trialradar.db.models import SyncRun as SyncRunRow
from trialradar.domain.versioning import (
    HASH_VERSION,
    CatalogEntry,
    TrialSnapshot,
    content_hash,
    decide_version,
    normalize,
)

logger = logging.getLogger(__name__)

# Errors that one trial's data can cause; anything else fails the page.
POISON_ERRORS = (DataError, IntegrityError)
MAX_ERROR_CHARS = 2_000
# Backoff exponents beyond this already exceed any sensible maximum; capping it
# keeps 2^n days inside PostgreSQL's interval range however often a topic fails.
MAX_BACKOFF_EXPONENT = 20

# Locks every topic row in MeSH ID order without sending them back (~6,000).
LOCK_ALL_TOPICS = text(
    "SELECT count(*) FROM (SELECT 1 FROM topics ORDER BY mesh_id FOR NO KEY UPDATE) AS locked"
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
        resumes=row.resumes,
    )


def _error_text(exc: Exception) -> str:
    """The database's message (no SQL, no parameters), truncated."""
    cause = getattr(exc, "orig", None) or exc
    return f"{type(cause).__name__}: {cause}"[:MAX_ERROR_CHARS]


def _same_slot(kind: RunKind, topic_id: str | None) -> Any:
    """The rows that compete for the one-running slot of this run."""
    if topic_id is not None:
        return SyncRunRow.topic_id == topic_id
    return and_(SyncRunRow.kind == kind, SyncRunRow.topic_id.is_(None))


def _texts(values: Iterable[str]) -> Any:
    """A list of strings as one bind parameter (text[])."""
    return literal(list(values), ARRAY(Text))


def _in(column_: Any, values: Iterable[str]) -> Any:
    """`column = ANY(:values)`: one parameter however many values."""
    return column_ == any_(_texts(values))


def _unnest(**arrays: Any) -> Any:
    """unnest(:a, :b, ...) AS anon(a, b, ...): parallel arrays as rows."""
    return func.unnest(*arrays.values()).table_valued(*arrays).render_derived()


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


# Columns of a new trial row and of a version row, with their SQL types: the
# rows are sent as one JSON document and typed by jsonb_to_recordset.
NEW_TRIAL_COLUMNS: dict[str, Any] = {
    "nct_id": Text(),
    "current_version": Integer(),
    "content_hash": Text(),
    "hash_version": Integer(),
    "derived": JSONB(),
    "last_update_posted": Date(),
    "overall_status": Text(),
    "phases": ARRAY(Text),
    "countries": ARRAY(Text),
}
VERSION_COLUMNS: dict[str, Any] = {
    "nct_id": Text(),
    "version": Integer(),
    "content_hash": Text(),
    "data": JSONB(),
}


def new_rows(snapshots: Sequence[TrialSnapshot]) -> list[dict[str, Any]]:
    """New trials (version 1) as JSON-ready rows."""
    rows = []
    for snap in snapshots:
        values = _trial_values(snap)
        posted = values["last_update_posted"]
        values["last_update_posted"] = posted.isoformat() if posted else None
        rows.append({"nct_id": snap.nct_id, "current_version": 1, **values})
    return rows


def _json_rows(columns: dict[str, Any], rows: list[dict[str, Any]]) -> Any:
    """SELECT * FROM jsonb_to_recordset(:rows) AS anon(col type, ...): one
    parameter for any number of rows, also with array or JSON columns (which
    unnest cannot carry: it flattens arrays of arrays)."""
    records = (
        func.jsonb_to_recordset(literal(rows, JSONB))
        .table_valued(*(column(name, type_) for name, type_ in columns.items()))
        .render_derived(with_types=True)
    )
    return select(*(records.c[name] for name in columns))


class SqlSyncRepository:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        max_attempts: int = 3,
        max_backoff: timedelta = timedelta(days=7),
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self._sessions = session_factory
        self._max_attempts = max_attempts
        self._max_backoff = max_backoff

    # Runs

    async def start_run(
        self, kind: RunKind, topic_id: str | None, query: TrialQuery, stale_before: datetime
    ) -> SyncRun:
        if (kind == "first_load") != (topic_id is not None):
            raise ValueError("a first load needs a topic; global runs have none")
        async with self._sessions() as session, session.begin():
            await self._take_over_stale(session, kind, topic_id, stale_before)
            return await self._insert_run(session, kind, topic_id, query)

    async def start_backfill(self, stale_before: datetime, max_ids: int) -> SyncRun | None:
        async with self._sessions() as session, session.begin():
            await self._take_over_stale(session, "backfill", None, stale_before)
            live = await session.scalar(
                select(SyncRunRow.id).where(
                    SyncRunRow.kind == "backfill", SyncRunRow.status == "running"
                )
            )
            if live is not None:
                raise SyncAlreadyRunning("backfill")
            while True:
                taken = (
                    await session.execute(
                        select(PendingFetch.nct_id, PendingFetch.reason, PendingFetch.attempts)
                        .order_by(PendingFetch.found_at, PendingFetch.nct_id)
                        .limit(max_ids)
                        .with_for_update()
                    )
                ).all()
                if not taken:
                    return None
                ids = [row.nct_id for row in taken]
                await session.execute(delete(PendingFetch).where(_in(PendingFetch.nct_id, ids)))
                # A 'missing' trial tracked by now was stored by another run
                # meanwhile (a first load racing the catalog): nothing to fetch.
                missing = [row.nct_id for row in taken if row.reason == "missing"]
                tracked = set(
                    await session.scalars(select(Trial.nct_id).where(_in(Trial.nct_id, missing)))
                )
                # Quarantined until released (release queues them again).
                held = await self._quarantined(session, ids)
                fetch = sorted(set(ids) - tracked - held)
                if fetch:
                    query = TrialQuery(nct_ids=tuple(fetch))
                    attempts = {
                        row.nct_id: row.attempts
                        for row in taken
                        if row.attempts and row.nct_id in fetch
                    }
                    return await self._insert_run(
                        session,
                        "backfill",
                        None,
                        query,
                        total_count=len(fetch),
                        backfill_attempts=attempts or None,
                    )

    async def last_catalog_started(self) -> datetime | None:
        async with self._sessions() as session:
            return await session.scalar(
                select(func.max(SyncRunRow.started_at)).where(
                    SyncRunRow.kind == "catalog", SyncRunRow.status == "succeeded"
                )
            )

    async def _take_over_stale(
        self, session: AsyncSession, kind: RunKind, topic_id: str | None, stale_before: datetime
    ) -> None:
        error = "stale: no heartbeat, taken over by a new run"
        taken_over = await session.scalars(
            update(SyncRunRow)
            .where(
                _same_slot(kind, topic_id),
                SyncRunRow.status == "running",
                SyncRunRow.heartbeat_at < stale_before,
            )
            .values(status="failed", finished_at=func.now(), error=error)
            .returning(SyncRunRow)
        )
        for row in list(taken_over):
            await self._release(session, row, error)

    async def _insert_run(
        self,
        session: AsyncSession,
        kind: RunKind,
        topic_id: str | None,
        query: TrialQuery,
        total_count: int | None = None,
        backfill_attempts: dict[str, int] | None = None,
    ) -> SyncRun:
        try:
            async with session.begin_nested():
                row = await session.scalar(
                    insert(SyncRunRow)
                    .values(
                        kind=kind,
                        topic_id=topic_id,
                        query=query.to_json(),
                        total_count=total_count,
                        backfill_attempts=backfill_attempts,
                    )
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

    async def fail_run(self, run_id: uuid.UUID, error: str, *, at_page: int | None = None) -> bool:
        running = and_(SyncRunRow.id == run_id, SyncRunRow.status == "running")
        if at_page is not None:
            running = and_(running, SyncRunRow.next_page_seq == at_page)
        error = error[:MAX_ERROR_CHARS]
        async with self._sessions() as session, session.begin():
            failed = await session.scalar(
                update(SyncRunRow)
                .where(running)
                .values(status="failed", finished_at=func.now(), error=error)
                .returning(SyncRunRow)
            )
            if failed is None:
                return False
            await self._release(session, failed, error)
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
                    or_(Topic.loaded_at.is_(None), Topic.reload_requested_at > Topic.loaded_at),
                    or_(
                        Topic.load_failures < self._max_attempts,
                        Topic.last_load_failed_at.is_(None),
                        Topic.last_load_failed_at + self._backoff() <= func.now(),
                    ),
                    Topic.mesh_id.in_(select(followed_topics.c.mesh_id)),
                    Topic.mesh_id.not_in(running),
                )
                .order_by(Topic.mesh_id)
            )
            return list(rows)

    def _backoff(self) -> Any:
        """A backed-off topic's wait: 1 day x 2^(failures - max_attempts),
        at most max_backoff (SQL, per row)."""
        exponent = func.least(Topic.load_failures - self._max_attempts, MAX_BACKOFF_EXPONENT)
        days = func.least(func.power(2, exponent), self._max_backoff / timedelta(days=1))
        # In seconds, so a max_backoff that is not whole days works too.
        return func.make_interval(0, 0, 0, 0, 0, 0, cast(days * 86_400, Double))

    async def requeue_exhausted_trials(self) -> int:
        async with self._sessions() as session, session.begin():
            ids = list(
                await session.scalars(
                    delete(QuarantinedTrial)
                    .where(
                        QuarantinedTrial.reason == "retry_exhausted",
                        QuarantinedTrial.last_seen_at
                        <= func.now() - literal(self._max_backoff, Interval()),
                    )
                    .returning(QuarantinedTrial.nct_id)
                )
            )
            await self._queue_fetches(session, sorted(ids), "drift")
            return len(ids)

    async def claim_stale_runs(self, stale_before: datetime) -> StaleRuns:
        stale = and_(SyncRunRow.status == "running", SyncRunRow.heartbeat_at < stale_before)
        error = (
            f"stale again after {self._max_attempts} resumes: given up "
            "(the page times out, crashes or its message is lost)"
        )
        async with self._sessions() as session, session.begin():
            given_up = list(
                await session.scalars(
                    update(SyncRunRow)
                    .where(stale, SyncRunRow.resumes >= self._max_attempts)
                    .values(status="failed", finished_at=func.now(), error=error)
                    .returning(SyncRunRow)
                )
            )
            for row in given_up:
                await self._release(session, row, error)
            resumed = await session.scalars(
                update(SyncRunRow)
                .where(stale)
                .values(heartbeat_at=func.now(), resumes=SyncRunRow.resumes + 1)
                .returning(SyncRunRow)
            )
            return StaleRuns(
                resumed=sorted((_to_run(row) for row in resumed), key=lambda r: r.started_at),
                failed=sorted((_to_run(row) for row in given_up), key=lambda r: r.started_at),
            )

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
            if await self._lock_run_at(session, run_id, page_seq) is None:
                return SavePageResult(applied=False)

            unique = _unique_by_nct_id(snapshots)
            await self._mark_seen(session, run_id, [s.nct_id for s in unique])
            held = await self._quarantined(session, [s.nct_id for s in unique])
            storable = [s for s in unique if s.nct_id not in held]
            followed: frozenset[str] = frozenset()
            if keep is KeepRule.FOLLOWED_OR_TRACKED:
                followed = await self._followed(session)
            try:
                async with session.begin_nested():
                    stored, new_versions, skipped = await self._store_trials(
                        session, run_id, storable, keep, followed
                    )
                poisoned = 0
            except POISON_ERRORS:
                stored, new_versions, skipped, poisoned = await self._store_one_by_one(
                    session, run_id, storable, keep, followed
                )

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
                quarantined=len(held) + poisoned,
                finished=finished,
            )

    async def _store_one_by_one(
        self,
        session: AsyncSession,
        run_id: uuid.UUID,
        snapshots: list[TrialSnapshot],
        keep: KeepRule,
        followed: frozenset[str],
    ) -> tuple[int, int, int, int]:
        """The page again, trial by trial, each in its own savepoint: a trial
        that fails is quarantined, the others are stored. Returns (stored,
        new_versions, skipped, quarantined)."""
        stored = new_versions = skipped = poisoned = 0
        for snap in snapshots:
            try:
                async with session.begin_nested():
                    one = await self._store_trials(session, run_id, [snap], keep, followed)
            except POISON_ERRORS as exc:
                poisoned += 1
                error = _error_text(exc)
                await self._quarantine(session, [snap.nct_id], error, run_id, "data_error")
                logger.error(
                    "Trial quarantined: it could not be stored",
                    extra={"sync_run_id": str(run_id), "nct_id": snap.nct_id, "error": error},
                )
                continue
            stored, new_versions, skipped = (
                stored + one[0],
                new_versions + one[1],
                skipped + one[2],
            )
        return stored, new_versions, skipped, poisoned

    async def fall_back_to_reloads(self, run_id: uuid.UUID, total_count: int | None) -> int | None:
        async with self._sessions() as session, session.begin():
            run = await self._lock_run_at(session, run_id, 0)
            if run is None or run.kind != "daily":
                return None
            # Topic locks in MeSH ID order, like follows and the catalog swap.
            topics = list(
                await session.scalars(
                    select(Topic.mesh_id)
                    .where(Topic.mesh_id.in_(select(followed_topics.c.mesh_id)))
                    .order_by(Topic.mesh_id)
                    .with_for_update(key_share=True)
                )
            )
            if topics:
                await session.execute(
                    update(Topic)
                    .where(_in(Topic.mesh_id, topics))
                    .values(reload_requested_at=func.now())
                )
            await session.execute(
                update(SyncRunRow)
                .where(SyncRunRow.id == run_id)
                .values(fallback=True, total_count=total_count, heartbeat_at=func.now())
            )
            await self._finish(session, run_id)
            return len(topics)

    # Catalog pages

    async def save_catalog_page(
        self,
        run_id: uuid.UUID,
        page_seq: int,
        entries: Sequence[CatalogEntry],
        *,
        next_page_token: str | None,
        total_count: int | None,
    ) -> CatalogPageResult:
        async with self._sessions() as session, session.begin():
            run = await self._lock_run_at(session, run_id, page_seq)
            if run is None:
                return CatalogPageResult(applied=False)

            by_id = {entry.nct_id: entry for entry in entries}
            first_seen = await self._mark_seen(session, run_id, sorted(by_id))
            await self._count_topics(session, run_id, [by_id[n] for n in sorted(first_seen)])
            missing, drifted = await self._find_refetches(session, by_id)
            await self._queue_fetches(session, missing, "missing")
            await self._queue_fetches(session, drifted, "drift")

            values: dict[str, Any] = {
                "next_page_seq": SyncRunRow.next_page_seq + 1,
                "page_token": next_page_token,
                "heartbeat_at": func.now(),
                "fetched": SyncRunRow.fetched + len(entries),
            }
            if total_count is not None:
                values["total_count"] = total_count
            await session.execute(
                update(SyncRunRow).where(SyncRunRow.id == run_id).values(**values)
            )

            swap = finished = None
            if next_page_token is None:
                swap = await self._swap_topics(session, run_id, run.started_at)
                finished = await self._finish(session, run_id)
            return CatalogPageResult(
                applied=True,
                first_seen=len(first_seen),
                missing=len(missing),
                drifted=len(drifted),
                finished=finished,
                swap=swap,
            )

    async def _count_topics(
        self, session: AsyncSession, run_id: uuid.UUID, entries: Sequence[CatalogEntry]
    ) -> None:
        """Add studies seen for the first time to the run's per-topic counts."""
        counts: dict[str, int] = {}
        terms: dict[str, str] = {}
        for entry in entries:
            for mesh_id, term in entry.topics.items():
                counts[mesh_id] = counts.get(mesh_id, 0) + 1
                terms[mesh_id] = term
        if not counts:
            return
        mesh_ids = sorted(counts)
        rows = _unnest(
            mesh_id=_texts(mesh_ids),
            term=_texts(terms[m] for m in mesh_ids),
            study_count=literal([counts[m] for m in mesh_ids], ARRAY(Integer)),
        )
        stmt = pg_insert(CatalogTopic).from_select(
            ["sync_run_id", "mesh_id", "term", "study_count"],
            select(
                literal(run_id, PG_UUID(as_uuid=True)),
                rows.c.mesh_id,
                rows.c.term,
                rows.c.study_count,
            ),
        )
        await session.execute(
            stmt.on_conflict_do_update(
                index_elements=[CatalogTopic.sync_run_id, CatalogTopic.mesh_id],
                set_={
                    "study_count": CatalogTopic.study_count + stmt.excluded.study_count,
                    "term": stmt.excluded.term,
                },
            )
        )

    async def _find_refetches(
        self, session: AsyncSession, by_id: dict[str, CatalogEntry]
    ) -> tuple[list[str], list[str]]:
        """(missing, drifted): untracked trials that map to a followed topic,
        and tracked trials whose stored topics differ from the catalog's.

        Plain reads, no locks: trial_topics has one writer, save_page. A race
        with a daily run can report a false drift; that costs one extra fetch.
        """
        if not by_id:
            return [], []
        tracked = set(await session.scalars(select(Trial.nct_id).where(_in(Trial.nct_id, by_id))))
        stored: dict[str, set[str]] = {nct_id: set() for nct_id in tracked}
        if tracked:
            rows = await session.execute(
                select(TrialTopic.nct_id, TrialTopic.mesh_id).where(_in(TrialTopic.nct_id, tracked))
            )
            for nct_id, mesh_id in rows:
                stored[nct_id].add(mesh_id)
        drifted = sorted(n for n in tracked if set(by_id[n].topics) != stored[n])
        followed = await self._followed(session)
        missing = sorted(
            n for n, entry in by_id.items() if n not in tracked and followed & set(entry.topics)
        )
        return missing, drifted

    async def _swap_topics(
        self, session: AsyncSession, run_id: uuid.UUID, started_at: datetime
    ) -> CatalogSwap:
        """The run's counts replace those in topics. Topics the catalog no
        longer reports get study_count 0 and are never deleted: users and
        bundles may still refer to them.

        Every topic row is locked first, in MeSH ID order: the order changes to
        follows take them in (db.topics), so the swap never holds one topic
        while waiting for another and cannot deadlock with a bundle follow.
        Follows wait meanwhile, at most their lock timeout (then HTTP 503).
        """
        await session.execute(LOCK_ALL_TOPICS)
        as_of = literal(started_at, DateTime(timezone=True))
        absent = ~exists().where(
            CatalogTopic.sync_run_id == run_id, CatalogTopic.mesh_id == Topic.mesh_id
        )
        followed_now_empty = tuple(
            await session.scalars(
                select(Topic.mesh_id)
                .where(
                    absent,
                    Topic.study_count.is_distinct_from(0),
                    Topic.mesh_id.in_(select(followed_topics.c.mesh_id)),
                )
                .order_by(Topic.mesh_id)
            )
        )
        await session.execute(
            update(Topic).where(absent).values(study_count=0, refreshed_at=started_at)
        )
        upsert = pg_insert(Topic).from_select(
            ["mesh_id", "term", "study_count", "refreshed_at"],
            select(CatalogTopic.mesh_id, CatalogTopic.term, CatalogTopic.study_count, as_of).where(
                CatalogTopic.sync_run_id == run_id
            ),
        )
        result = await session.execute(
            upsert.on_conflict_do_update(
                index_elements=[Topic.mesh_id],
                set_={
                    "term": upsert.excluded.term,
                    "study_count": upsert.excluded.study_count,
                    "refreshed_at": upsert.excluded.refreshed_at,
                },
            )
        )
        return CatalogSwap(
            topics=result.rowcount,  # type: ignore[attr-defined]
            followed_now_empty=followed_now_empty,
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
                update(Topic)
                .where(Topic.mesh_id == row.topic_id)
                .values(loaded_at=row.started_at, load_failures=0, last_load_failed_at=None)
            )
        seen = await session.scalar(select(func.count()).where(SyncRunTrial.sync_run_id == run_id))
        await self._forget_seen(session, run_id)
        return FinishedRun(run=_to_run(row), distinct_trials=seen or 0)

    async def _lock_run_at(
        self, session: AsyncSession, run_id: uuid.UUID, page_seq: int
    ) -> SyncRunRow | None:
        """The run row, locked, if it is running and at this page."""
        return await session.scalar(
            select(SyncRunRow)
            .where(
                SyncRunRow.id == run_id,
                SyncRunRow.status == "running",
                SyncRunRow.next_page_seq == page_seq,
            )
            .with_for_update()
        )

    async def _mark_seen(
        self, session: AsyncSession, run_id: uuid.UUID, nct_ids: Sequence[str]
    ) -> set[str]:
        """Record the trials in sync_run_trials; returns those seen for the
        first time by this run."""
        if not nct_ids:
            return set()
        ids = _unnest(nct_id=_texts(nct_ids))
        rows = await session.scalars(
            pg_insert(SyncRunTrial)
            .from_select(
                ["sync_run_id", "nct_id"],
                select(literal(run_id, PG_UUID(as_uuid=True)), ids.c.nct_id),
            )
            .on_conflict_do_nothing()
            .returning(SyncRunTrial.nct_id)
        )
        return set(rows)

    async def _forget_seen(self, session: AsyncSession, run_id: uuid.UUID) -> None:
        """Delete what a run kept only while running."""
        await session.execute(delete(SyncRunTrial).where(SyncRunTrial.sync_run_id == run_id))
        await session.execute(delete(CatalogTopic).where(CatalogTopic.sync_run_id == run_id))

    async def _release(self, session: AsyncSession, run: SyncRunRow, error: str) -> None:
        """A run ended without success (failed or taken over): drop its per-run
        rows. A backfill puts all its frozen IDs back into pending_fetch with
        one more attempt, since it is unknown which batches were stored
        (re-fetching is harmless); IDs at the maximum are quarantined instead.
        A first load counts one more consecutive failure of its topic."""
        await self._forget_seen(session, run.id)
        if run.kind == "backfill":
            earlier = run.backfill_attempts or {}
            again: list[str] = []
            attempts: list[int] = []
            given_up: list[str] = []
            for nct_id in TrialQuery.from_json(run.query).nct_ids:
                count = earlier.get(nct_id, 0) + 1
                if count >= self._max_attempts:
                    given_up.append(nct_id)
                else:
                    again.append(nct_id)
                    attempts.append(count)
            # As 'drift': fetched even if tracked by then, since it is unknown
            # which of them were drifted trials whose topics are stale.
            await self._queue_fetches(session, again, "drift", attempts)
            if given_up:
                await self._quarantine(
                    session,
                    given_up,
                    f"in {self._max_attempts} failed backfills; last: {error}",
                    run.id,
                    "retry_exhausted",
                )
                logger.error(
                    "Trials quarantined: their backfills kept failing",
                    extra={"sync_run_id": str(run.id), "count": len(given_up), "error": error},
                )
        elif run.kind == "first_load":
            failures = await session.scalar(
                update(Topic)
                .where(Topic.mesh_id == run.topic_id)
                .values(load_failures=Topic.load_failures + 1, last_load_failed_at=func.now())
                .returning(Topic.load_failures)
            )
            if failures == self._max_attempts:
                logger.error(
                    "Topic load backed off: its first load failed too often in a row",
                    extra={
                        "sync_run_id": str(run.id),
                        "mesh_id": run.topic_id,
                        "load_failures": failures,
                        "error": error,
                    },
                )

    async def _queue_fetches(
        self,
        session: AsyncSession,
        nct_ids: Sequence[str],
        reason: str,
        attempts: Sequence[int] | None = None,
    ) -> None:
        """Queue NCT IDs; an ID queued for both reasons keeps 'drift', the one
        a backfill never skips, and the higher attempt count."""
        if not nct_ids:
            return
        counts = list(attempts) if attempts is not None else [0] * len(nct_ids)
        ids = _unnest(nct_id=_texts(nct_ids), attempts=literal(counts, ARRAY(Integer)))
        # One row per ID: ON CONFLICT DO UPDATE may touch a row only once per statement.
        rows = select(ids.c.nct_id, literal(reason, Text), func.max(ids.c.attempts)).group_by(
            ids.c.nct_id
        )
        stmt = pg_insert(PendingFetch).from_select(["nct_id", "reason", "attempts"], rows)
        await session.execute(
            stmt.on_conflict_do_update(
                index_elements=[PendingFetch.nct_id],
                set_={
                    "reason": case(
                        (stmt.excluded.reason == "drift", "drift"), else_=PendingFetch.reason
                    ),
                    "attempts": func.greatest(PendingFetch.attempts, stmt.excluded.attempts),
                },
            )
        )

    async def _quarantined(self, session: AsyncSession, nct_ids: Sequence[str]) -> set[str]:
        if not nct_ids:
            return set()
        return set(
            await session.scalars(
                select(QuarantinedTrial.nct_id).where(_in(QuarantinedTrial.nct_id, nct_ids))
            )
        )

    async def _quarantine(
        self,
        session: AsyncSession,
        nct_ids: Sequence[str],
        error: str,
        run_id: uuid.UUID,
        reason: str,
    ) -> None:
        """Record trials as quarantined (again: last_seen_at, reason and error
        move on)."""
        ids = _unnest(nct_id=_texts(sorted(set(nct_ids))))
        stmt = pg_insert(QuarantinedTrial).from_select(
            ["nct_id", "reason", "error", "sync_run_id"],
            select(
                ids.c.nct_id,
                literal(reason, Text),
                literal(error[:MAX_ERROR_CHARS], Text),
                literal(run_id, PG_UUID(as_uuid=True)),
            ),
        )
        await session.execute(
            stmt.on_conflict_do_update(
                index_elements=[QuarantinedTrial.nct_id],
                set_={
                    "reason": stmt.excluded.reason,
                    "error": stmt.excluded.error,
                    "sync_run_id": stmt.excluded.sync_run_id,
                    "last_seen_at": func.now(),
                },
            )
        )

    async def _followed(self, session: AsyncSession) -> frozenset[str]:
        return frozenset(await session.scalars(select(followed_topics.c.mesh_id).distinct()))

    async def _lock_trials(self, session: AsyncSession, nct_ids: Sequence[str]) -> dict[str, Trial]:
        if not nct_ids:
            return {}
        rows = await session.scalars(
            select(Trial)
            .where(_in(Trial.nct_id, nct_ids))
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
        followed: frozenset[str],
    ) -> tuple[int, int, int]:
        """Returns (stored, new_versions, skipped). `followed`: the followed
        topics, for KeepRule.FOLLOWED_OR_TRACKED."""
        existing = await self._lock_trials(session, [s.nct_id for s in snapshots])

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
                .from_select(list(NEW_TRIAL_COLUMNS), _json_rows(NEW_TRIAL_COLUMNS, new_rows(new)))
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
        rows = _json_rows(
            VERSION_COLUMNS,
            [
                {
                    "nct_id": snap.nct_id,
                    "version": version,
                    "content_hash": snap.content_hash,
                    "data": snap.normalized,
                }
                for snap, version in versions
            ],
        ).subquery()
        await session.execute(
            insert(TrialVersion).from_select(
                [*VERSION_COLUMNS, "sync_run_id"],
                select(*rows.c, literal(run_id, PG_UUID(as_uuid=True))),
            )
        )

    async def _replace_topics(
        self, session: AsyncSession, snapshots: Sequence[TrialSnapshot]
    ) -> None:
        """trial_topics follows the latest derivedSection of each stored trial."""
        if not snapshots:
            return
        await session.execute(
            delete(TrialTopic).where(_in(TrialTopic.nct_id, [s.nct_id for s in snapshots]))
        )
        pairs = [(snap.nct_id, mesh_id) for snap in snapshots for mesh_id in sorted(snap.topic_ids)]
        if pairs:
            links = _unnest(
                nct_id=_texts(nct_id for nct_id, _ in pairs),
                mesh_id=_texts(mesh_id for _, mesh_id in pairs),
            )
            await session.execute(
                insert(TrialTopic).from_select(
                    ["nct_id", "mesh_id"], select(links.c.nct_id, links.c.mesh_id)
                )
            )
