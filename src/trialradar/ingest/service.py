"""Ingestion: sync runs that page through ClinicalTrials.gov, one page per
message, and store trials with their versions.

A run is a chain of page messages on the ingest queue. Each message is handled
by `handle_page`: a cheap read of the run decides whether the page is still due
(duplicates are acked without calling the API), the page is fetched with the
run's frozen query and checkpoint token, stored in one transaction that also
advances the checkpoint (SyncRepository.save_page, the authority on duplicates),
and only after that commit the next page is enqueued.

`plan_daily` (EventBridge Scheduler, once a day) resumes stale runs from their
checkpoint, starts the first load of every followed topic never loaded, and
starts the global daily run of everything updated since the watermark.

Communicates with the explain service only through the queue and the database
(enforced by import-linter).
"""

import enum
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from trialradar.clients.ports import (
    IngestQueue,
    InvalidPageToken,
    KeepRule,
    PageTask,
    RunKind,
    SyncAlreadyRunning,
    SyncRepository,
    SyncRun,
    TrialQuery,
    TrialSource,
    TrialSourceError,
)
from trialradar.domain.versioning import TrialSnapshot, snapshot

logger = logging.getLogger(__name__)

# What a page of each run kind stores. The catalog run has its own flow
# (a later step) and is not handled here.
KEEP_RULES: Mapping[RunKind, KeepRule] = {
    "first_load": KeepRule.ALL,
    "daily": KeepRule.FOLLOWED_OR_TRACKED,
}


@dataclass(frozen=True, slots=True)
class IngestLimits:
    # A running run without a saved page for this long is resumed or taken over.
    stale_after: timedelta
    # See Settings.sync_resend_after_seconds.
    resend_after: timedelta
    # A first load of a topic with more studies fails (cost guard).
    topic_max_studies: int
    # Pages per run kind, restarts included.
    max_pages: Mapping[RunKind, int]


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


def daily_query(watermark: datetime) -> TrialQuery:
    """Everything updated since the day before the watermark: the API filters by
    posting date (US Eastern), so one day of overlap covers the time zone gap
    and a run that started just before midnight. Re-fetching a trial is
    harmless: an unchanged hash creates no version."""
    return TrialQuery(since=watermark.astimezone(UTC).date() - timedelta(days=1))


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
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._source = source
        self._repo = repository
        self._queue = queue
        self._limits = limits
        self._now = clock

    # Starting runs

    async def start_first_load(self, mesh_id: str) -> SyncRun | None:
        """Start loading every trial of a topic (all statuses). None when its
        first load is already running."""
        return await self._start("first_load", mesh_id, TrialQuery(mesh_id=mesh_id))

    async def plan_daily(self) -> PlanResult:
        now = self._now()
        resumed = await self._repo.claim_stale_runs(now - self._limits.stale_after)
        for run in resumed:
            await self._queue.send_page(PageTask(run.id, run.next_page_seq))
            logger.warning(
                "Stale sync run resumed from its checkpoint",
                extra={**_run_fields(run), "page_seq": run.next_page_seq},
            )

        first_loads = 0
        for mesh_id in await self._repo.topics_to_load():
            if await self.start_first_load(mesh_id) is not None:
                first_loads += 1

        daily = None
        watermark = await self._repo.daily_watermark()
        if watermark is None:
            logger.info("No daily sync run: no topic has been loaded yet")
        else:
            daily = await self._start("daily", None, daily_query(watermark))

        result = PlanResult(
            resumed=len(resumed), first_loads=first_loads, daily_started=daily is not None
        )
        logger.info(
            "Daily sync planned",
            extra={
                "resumed": result.resumed,
                "first_loads": result.first_loads,
                "daily_started": result.daily_started,
            },
        )
        return result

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

        keep = KEEP_RULES.get(run.kind)
        if keep is None:
            return await self._fail(
                run, f"{run.kind} runs are not handled by the page chain", fields
            )
        if task.page_seq >= self._limits.max_pages[run.kind]:
            return await self._fail(
                run, f"page limit reached: {self._limits.max_pages[run.kind]} pages", fields
            )

        try:
            page = await self._source.fetch_page(run.query, run.page_token)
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

        snapshots = self._snapshots(page.studies, fields)
        result = await self._repo.save_page(
            run.id,
            task.page_seq,
            snapshots,
            next_page_token=page.next_page_token,
            total_count=page.total_count,
            keep=keep,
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
                "new_versions": result.new_versions,
            },
        )
        if result.finished is None:
            await self._queue.send_page(PageTask(run.id, task.page_seq + 1))
            return PageOutcome.STORED

        finished = result.finished
        done = {
            **_run_fields(finished.run),
            "pages": finished.run.next_page_seq,
            "fetched": finished.run.fetched,
            "distinct_trials": finished.distinct_trials,
            "total_count": finished.run.total_count,
            "new_versions": finished.run.new_versions,
        }
        total = finished.run.total_count
        if total is not None and finished.distinct_trials < total:
            logger.warning("Sync run saw fewer distinct trials than the source counted", extra=done)
        logger.info("Sync run finished", extra=done)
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

    def _snapshots(
        self, studies: Sequence[Mapping[str, Any]], fields: dict[str, Any]
    ) -> list[TrialSnapshot]:
        snapshots: list[TrialSnapshot] = []
        invalid = 0
        for study in studies:
            try:
                snapshots.append(snapshot(study))
            except ValueError:
                invalid += 1
        if invalid:
            logger.warning(
                "Studies without a valid NCT ID were skipped", extra={**fields, "count": invalid}
            )
        return snapshots

    async def _fail(self, run: SyncRun, error: str, fields: dict[str, Any]) -> PageOutcome:
        if await self._repo.fail_run(run.id, error):
            logger.error("Sync run failed", extra={**fields, "error": error})
        return PageOutcome.FAILED
