"""Ingestion: sync runs that page through ClinicalTrials.gov, one page per
message, and store trials with their versions.

A run is a chain of page messages on the ingest queue. Each message is handled
by `handle_page`: a cheap read of the run decides whether the page is still due
(duplicates are acked without calling the API), the page is fetched with the
run's frozen query and checkpoint token, stored in one transaction that also
advances the checkpoint (SyncRepository.save_page, the authority on duplicates),
and only after that commit the next page is enqueued.

`plan_daily` (EventBridge Scheduler, once a day) resumes stale runs from their
checkpoint (or fails those resumed too often), starts the first load of every
followed topic never loaded or due for a reload, starts
the global daily run of everything updated since the watermark, the weekly
catalog run when it is due, and a backfill when NCT IDs are pending.

A daily run whose gap is longer than its page budget (page 0's total_count
above max_pages x page_size, e.g. after weeks without a successful daily run)
fetches nothing: it requests a reload of every followed topic and finishes as
succeeded, so the watermark moves on, and the reloads start at once. Tracked
trials outside followed topics miss that gap until the weekly catalog run.

The catalog run scans every study's MeSH terms: it refreshes topics (term,
study_count) and queues into pending_fetch the trials to fetch by NCT ID
(untracked ones of followed topics, tracked ones whose topics drifted). It never
writes trials or trial_topics; a backfill run fetches the queued IDs in batches
through the same page chain, and save_page stays their only writer.

Communicates with the explain service only through the queue and the database
(enforced by import-linter).
"""

import enum
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, TypeVar

from trialradar.clients.ports import (
    CatalogPageResult,
    FinishedRun,
    IngestQueue,
    InvalidPageToken,
    KeepRule,
    PageTask,
    RunKind,
    SyncAlreadyRunning,
    SyncRepository,
    SyncRun,
    TrialPage,
    TrialQuery,
    TrialSource,
    TrialSourceError,
    first_load_query,
)
from trialradar.domain.versioning import CatalogEntry, TrialSnapshot, catalog_entry, snapshot

logger = logging.getLogger(__name__)

T = TypeVar("T", TrialSnapshot, CatalogEntry)

# What a page of each trial-storing run kind keeps. The catalog run stores no
# trials (see _catalog_page).
KEEP_RULES: Mapping[RunKind, KeepRule] = {
    "first_load": KeepRule.ALL,
    "daily": KeepRule.FOLLOWED_OR_TRACKED,
    "backfill": KeepRule.ALL,
}
# A catalog run is due when none succeeded that started within this period.
CATALOG_EVERY = timedelta(days=7)


@dataclass(frozen=True, slots=True)
class IngestLimits:
    # A running run without a saved page for this long is resumed or taken over.
    stale_after: timedelta
    # See Settings.sync_resend_after_seconds.
    resend_after: timedelta
    # A first load of a topic with more studies fails (cost guard).
    topic_max_studies: int
    # A catalog run reporting more studies fails at its first page.
    catalog_max_studies: int
    # NCT IDs one backfill run takes from pending_fetch.
    backfill_max_ids: int
    # NCT IDs per backfill page (one filter.ids request).
    ids_per_request: int
    # Pages per run kind, restarts included.
    max_pages: Mapping[RunKind, int]
    # Studies per page: with max_pages, the daily run's budget.
    page_size: int = 1_000


class PageOutcome(enum.Enum):
    STORED = "stored"  # stored, next page enqueued
    FINISHED = "finished"  # last page stored, run succeeded
    RESTARTED = "restarted"  # invalid page token, run starts over
    FAILED = "failed"  # permanent error, run failed
    DUPLICATE = "duplicate"  # page already stored (or being stored); acked
    RESENT = "resent"  # duplicate of the last saved page; next page re-sent
    AHEAD = "ahead"  # page beyond the checkpoint; acked
    NOT_RUNNING = "not_running"  # run missing, finished or failed; acked


@dataclass(frozen=True, slots=True)
class PlanResult:
    resumed: int
    first_loads: int
    daily_started: bool
    catalog_started: bool = False
    backfill_started: bool = False
    # Stale runs failed instead of resumed: resumed too often.
    given_up: int = 0
    # Trials quarantined by failed backfills, queued again after the backoff.
    requeued: int = 0


def daily_query(watermark: datetime) -> TrialQuery:
    """Everything updated since the day before the watermark: the API filters by
    posting date (US Eastern), so one day of overlap covers the time zone gap
    and a run that started just before midnight. Re-fetching a trial is
    harmless: an unchanged hash creates no version."""
    return TrialQuery(since=watermark.astimezone(UTC).date() - timedelta(days=1))


def backfill_request(run: SyncRun, ids_per_request: int) -> tuple[TrialQuery, str | None]:
    """The request of a backfill run's next page and the checkpoint after it.

    The frozen query holds every NCT ID of the run; the checkpoint's page token
    is the offset of the next batch ("400", "800", ...; None for the first).
    So each request comes only from the frozen query and the checkpoint.
    """
    ids = run.query.nct_ids
    offset = int(run.page_token or 0)
    end = offset + ids_per_request
    return TrialQuery(nct_ids=ids[offset:end]), (str(end) if end < len(ids) else None)


def _run_fields(run: SyncRun) -> dict[str, Any]:
    return {"sync_run_id": str(run.id), "kind": run.kind, "topic_id": run.topic_id}


class IngestService:
    def __init__(
        self,
        source: TrialSource,
        repository: SyncRepository,
        queue: IngestQueue,
        limits: IngestLimits,
        *,
        catalog_auto_start: bool = True,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._source = source
        self._repo = repository
        self._queue = queue
        self._limits = limits
        self._catalog_auto_start = catalog_auto_start
        self._now = clock

    # Starting runs

    async def start_first_load(self, mesh_id: str) -> SyncRun | None:
        """Start loading every trial of a topic (all statuses). None when its
        first load is already running."""
        return await self._start("first_load", mesh_id, first_load_query(mesh_id))

    async def plan_daily(self) -> PlanResult:
        now = self._now()
        stale = await self._repo.claim_stale_runs(now - self._limits.stale_after)
        for run in stale.failed:
            logger.error(
                "Stale sync run failed: resumed too often without finishing",
                extra={**_run_fields(run), "resumes": run.resumes, "page_seq": run.next_page_seq},
            )
        resumed = stale.resumed
        for run in resumed:
            await self._queue.send_page(PageTask(run.id, run.next_page_seq))
            logger.warning(
                "Stale sync run resumed from its checkpoint",
                extra={**_run_fields(run), "page_seq": run.next_page_seq, "resumes": run.resumes},
            )

        first_loads = await self._start_due_loads()

        daily = None
        watermark = await self._repo.daily_watermark()
        if watermark is None:
            logger.info("No daily sync run: no topic has been loaded yet")
        else:
            daily = await self._start("daily", None, daily_query(watermark))

        catalog = None
        last_catalog = await self._repo.last_catalog_started()
        if last_catalog is None or now - last_catalog >= CATALOG_EVERY:
            if self._catalog_auto_start:
                catalog = await self.start_catalog()
            else:
                logger.info("Catalog run due but not started: catalog_auto_start is off")

        requeued = await self._repo.requeue_exhausted_trials()
        if requeued:
            logger.info(
                "Quarantined trials queued again after their backoff", extra={"count": requeued}
            )
        backfill = await self.start_backfill()
        # Reconciliation: a sweep finds whatever a lost detect message left.
        await self._queue.request_detection()

        result = PlanResult(
            resumed=len(resumed),
            first_loads=first_loads,
            daily_started=daily is not None,
            catalog_started=catalog is not None,
            backfill_started=backfill is not None,
            given_up=len(stale.failed),
            requeued=requeued,
        )
        logger.info(
            "Daily sync planned",
            extra={
                "resumed": result.resumed,
                "first_loads": result.first_loads,
                "daily_started": result.daily_started,
                "catalog_started": result.catalog_started,
                "backfill_started": result.backfill_started,
                "given_up": result.given_up,
                "requeued": result.requeued,
            },
        )
        return result

    async def _start_due_loads(self) -> int:
        """First loads of followed topics never loaded or due for a reload."""
        started = 0
        for mesh_id in await self._repo.topics_to_load():
            if await self.start_first_load(mesh_id) is not None:
                started += 1
        return started

    async def start_catalog(self) -> SyncRun | None:
        """Start a catalog run (the daily plan does when it is due and
        catalog_auto_start is on). None when one is already running."""
        return await self._start("catalog", None, TrialQuery())

    async def start_backfill(self) -> SyncRun | None:
        """Start a backfill of the pending NCT IDs; None when nothing is pending
        or a backfill is already running."""
        stale_before = self._now() - self._limits.stale_after
        try:
            run = await self._repo.start_backfill(stale_before, self._limits.backfill_max_ids)
        except SyncAlreadyRunning:
            logger.info("Backfill not started: one is already running")
            return None
        if run is None:
            return None
        await self._queue.send_page(PageTask(run.id, 0))
        logger.info("Sync run started", extra={**_run_fields(run), "ids": run.total_count})
        return run

    async def _start(
        self, kind: RunKind, topic_id: str | None, query: TrialQuery
    ) -> SyncRun | None:
        """The query is computed here, once, and frozen on the run: every page is
        fetched with exactly this query. If sending page 0 fails, the run has no
        heartbeat and the next plan_daily resumes it."""
        stale_before = self._now() - self._limits.stale_after
        try:
            run = await self._repo.start_run(kind, topic_id, query, stale_before)
        except SyncAlreadyRunning:
            logger.info(
                "Sync run not started: one is already running",
                extra={"kind": kind, "topic_id": topic_id},
            )
            return None
        await self._queue.send_page(PageTask(run.id, 0))
        logger.info("Sync run started", extra=_run_fields(run))
        return run

    async def abandon_page(self, task: PageTask, error: str) -> bool:
        """The page's message failed on its last delivery and goes to the DLQ:
        fail the run, if it is still at this page, so the daily plan does not
        resume it from that page again and again. True if it was failed."""
        failed = await self._repo.fail_run(task.sync_run_id, error, at_page=task.page_seq)
        if failed:
            logger.error(
                "Sync run failed: its page failed on the last delivery",
                extra={
                    "sync_run_id": str(task.sync_run_id),
                    "page_seq": task.page_seq,
                    "error": error,
                },
            )
        return failed

    # Pages

    async def handle_page(self, task: PageTask) -> PageOutcome:
        """Fetch and store one page. Returns normally when the message is done
        with (stored, skipped or failed the run); raises TrialSourceUnavailable
        when the source is down, so the queue redelivers the message."""
        run = await self._repo.get_run(task.sync_run_id)
        if run is None or run.status != "running":
            logger.info(
                "Page skipped: sync run is not running",
                extra={
                    "sync_run_id": str(task.sync_run_id),
                    "page_seq": task.page_seq,
                    "status": run.status if run else None,
                },
            )
            return PageOutcome.NOT_RUNNING
        fields = {**_run_fields(run), "page_seq": task.page_seq}

        skip = await self._check_sequence(run, task, fields)
        if skip is not None:
            return skip

        limit = self._limits.max_pages[run.kind]
        if task.page_seq >= limit:
            return await self._fail(run, f"page limit reached: {limit} pages", fields)
        if run.kind == "catalog":
            return await self._catalog_page(run, task, fields)
        return await self._trial_page(run, task, fields)

    async def _fetch(
        self, run: SyncRun, task: PageTask, fields: dict[str, Any], query: TrialQuery | None
    ) -> TrialPage | PageOutcome:
        """The page from the source (the catalog when `query` is None), or the
        outcome when the source refused it. TrialSourceUnavailable propagates."""
        try:
            if query is None:
                return await self._source.fetch_catalog_page(run.page_token)
            token = None if run.kind == "backfill" else run.page_token
            return await self._source.fetch_page(query, token)
        except InvalidPageToken:
            if await self._repo.restart_run(run.id, task.page_seq):
                await self._queue.send_page(PageTask(run.id, task.page_seq + 1))
                logger.warning(
                    "Invalid page token: sync run restarts from its first page", extra=fields
                )
                return PageOutcome.RESTARTED
            return PageOutcome.DUPLICATE
        except TrialSourceError as exc:
            return await self._fail(run, f"source rejected the request: {exc}", fields)

    async def _trial_page(
        self, run: SyncRun, task: PageTask, fields: dict[str, Any]
    ) -> PageOutcome:
        if run.kind == "backfill":
            query, next_token = backfill_request(run, self._limits.ids_per_request)
        else:
            query, next_token = run.query, None
        page = await self._fetch(run, task, fields, query)
        if isinstance(page, PageOutcome):
            return page
        if run.kind != "backfill":
            next_token = page.next_page_token

        budget = self._limits.max_pages["daily"] * self._limits.page_size
        if (
            run.kind == "daily"
            and task.page_seq == 0
            and page.total_count is not None
            and page.total_count > budget
        ):
            return await self._fall_back(run, page.total_count, budget, fields)

        if (
            run.kind == "first_load"
            and page.total_count is not None
            and page.total_count > self._limits.topic_max_studies
        ):
            return await self._fail(
                run,
                f"total_count {page.total_count} exceeds topic_max_studies "
                f"{self._limits.topic_max_studies}",
                fields,
            )

        snapshots = self._parse(snapshot, page.studies, fields)
        result = await self._repo.save_page(
            run.id,
            task.page_seq,
            snapshots,
            next_page_token=next_token,
            # A backfill's total is the number of its IDs, set at its start.
            total_count=None if run.kind == "backfill" else page.total_count,
            keep=KEEP_RULES[run.kind],
        )
        if not result.applied:
            logger.info("Page already stored by a concurrent delivery", extra=fields)
            return PageOutcome.DUPLICATE

        logger.info(
            "Page stored",
            extra={
                **fields,
                "studies": len(page.studies),
                "stored": result.stored,
                "skipped": result.skipped,
                "quarantined": result.quarantined,
                "new_versions": result.new_versions,
            },
        )
        if result.finished is None:
            await self._queue.send_page(PageTask(run.id, task.page_seq + 1))
            return PageOutcome.STORED
        new_versions = result.finished.run.new_versions
        self._log_finished(result.finished, {"new_versions": new_versions})
        if new_versions:
            # After the commit: the sweep must see the new versions.
            await self._queue.request_detection()
        return PageOutcome.FINISHED

    async def _fall_back(
        self, run: SyncRun, total_count: int, budget: int, fields: dict[str, Any]
    ) -> PageOutcome:
        """The gap is too long for one daily run: reload the followed topics."""
        topics = await self._repo.fall_back_to_reloads(run.id, total_count)
        if topics is None:
            logger.info("Page already handled by a concurrent delivery", extra=fields)
            return PageOutcome.DUPLICATE
        logger.warning(
            "Daily gap exceeds the page budget: followed topics reload instead",
            extra={**fields, "total_count": total_count, "budget": budget, "topics": topics},
        )
        started = await self._start_due_loads()
        logger.info("Reloads started", extra={**fields, "first_loads": started})
        return PageOutcome.FINISHED

    async def _catalog_page(
        self, run: SyncRun, task: PageTask, fields: dict[str, Any]
    ) -> PageOutcome:
        page = await self._fetch(run, task, fields, None)
        if isinstance(page, PageOutcome):
            return page
        if page.total_count is not None and page.total_count > self._limits.catalog_max_studies:
            return await self._fail(
                run,
                f"total_count {page.total_count} exceeds catalog_max_studies "
                f"{self._limits.catalog_max_studies}: raise it with sync_max_pages_catalog",
                fields,
            )

        entries = self._parse(catalog_entry, page.studies, fields)
        result: CatalogPageResult = await self._repo.save_catalog_page(
            run.id,
            task.page_seq,
            entries,
            next_page_token=page.next_page_token,
            total_count=page.total_count,
        )
        if not result.applied:
            logger.info("Page already stored by a concurrent delivery", extra=fields)
            return PageOutcome.DUPLICATE

        logger.info(
            "Catalog page counted",
            extra={
                **fields,
                "studies": len(page.studies),
                "first_seen": result.first_seen,
                "missing": result.missing,
                "drifted": result.drifted,
            },
        )
        if result.finished is None:
            await self._queue.send_page(PageTask(run.id, task.page_seq + 1))
            return PageOutcome.STORED

        swap = result.swap
        assert swap is not None
        for mesh_id in swap.followed_now_empty:
            logger.warning(
                "Followed topic no longer in the catalog: study_count is 0",
                extra={**_run_fields(result.finished.run), "mesh_id": mesh_id},
            )
        self._log_finished(result.finished, {"topics": swap.topics})
        await self.start_backfill()
        return PageOutcome.FINISHED

    async def _check_sequence(
        self, run: SyncRun, task: PageTask, fields: dict[str, Any]
    ) -> PageOutcome | None:
        """The cheap pre-check before calling the source; save_page's lock stays
        the authority for two deliveries that both pass it."""
        if task.page_seq > run.next_page_seq:
            logger.warning(
                "Page message is ahead of the checkpoint",
                extra={**fields, "next_page_seq": run.next_page_seq},
            )
            return PageOutcome.AHEAD
        if task.page_seq == run.next_page_seq:
            return None
        quiet_for = self._now() - run.heartbeat_at
        if task.page_seq == run.next_page_seq - 1 and quiet_for >= self._limits.resend_after:
            # The function may have died between storing this page and sending
            # the next message: send it again (a duplicate is harmless).
            await self._queue.send_page(PageTask(run.id, run.next_page_seq))
            logger.warning(
                "Duplicate of the last stored page and the run is quiet: next page re-sent",
                extra={**fields, "next_page_seq": run.next_page_seq},
            )
            return PageOutcome.RESENT
        logger.info("Duplicate page message", extra=fields)
        return PageOutcome.DUPLICATE

    def _parse(
        self,
        parse: Callable[[Mapping[str, Any]], T],
        studies: Sequence[Mapping[str, Any]],
        fields: dict[str, Any],
    ) -> list[T]:
        parsed: list[T] = []
        invalid = 0
        for study in studies:
            try:
                parsed.append(parse(study))
            except ValueError:
                invalid += 1
        if invalid:
            logger.warning(
                "Studies without a valid NCT ID were skipped", extra={**fields, "count": invalid}
            )
        return parsed

    def _log_finished(self, finished: FinishedRun, counters: dict[str, Any]) -> None:
        done = {
            **_run_fields(finished.run),
            "pages": finished.run.next_page_seq,
            "fetched": finished.run.fetched,
            "distinct_trials": finished.distinct_trials,
            "total_count": finished.run.total_count,
            **counters,
        }
        total = finished.run.total_count
        if total is not None and finished.distinct_trials < total:
            logger.warning("Sync run saw fewer distinct trials than the source counted", extra=done)
        logger.info("Sync run finished", extra=done)

    async def _fail(self, run: SyncRun, error: str, fields: dict[str, Any]) -> PageOutcome:
        if await self._repo.fail_run(run.id, error):
            logger.error("Sync run failed", extra={**fields, "error": error})
        return PageOutcome.FAILED
