"""Lambda entry point for ingestion and change detection, triggered by the
ingest queue (SQS): pages, the daily plan, catalog starts and detect_changes
sweeps.

The event source mapping delivers one message per invocation (batch size 1)
and must set `function_response_types = ["ReportBatchItemFailures"]`: without
it, AWS ignores the batchItemFailures returned here, treats the batch as a
success and deletes a failed message.

Every message ends in one of two ways:
- done (the service stored, skipped or failed its run): acked;
- reported as a batch item failure, so SQS delivers it again after the
  visibility timeout and moves it to the DLQ after maxReceiveCount: the
  source is unavailable (WARNING), the message is malformed or anything
  unexpected happened (ERROR with the stack trace).

A page that fails on its last delivery (ApproximateReceiveCount reaches
maxReceiveCount) fails its run first, in its own transaction: the message
still goes to the DLQ, but the run ends failed instead of being resumed from
that page by every daily plan.

The handler never raises, so one bad message never fails the others. Message
bodies are not logged; a run appears as its sync_run_id.
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import boto3
import httpx

from trialradar.changes.service import ChangeDetector
from trialradar.clients.clinicaltrials import ClinicalTrialsGovSource
from trialradar.clients.explain_queue import SqsExplainQueue
from trialradar.clients.ingest_queue import Command, SqsIngestQueue, decode
from trialradar.clients.ports import PageTask, TrialSourceUnavailable
from trialradar.config import Settings, get_settings
from trialradar.db.changes import SqlChangeRepository
from trialradar.db.session import get_session_factory
from trialradar.db.sync import SqlSyncRepository
from trialradar.ingest.service import IngestLimits, IngestService

logger = logging.getLogger(__name__)

BatchResponse = dict[str, list[dict[str, str]]]


def limits(settings: Settings) -> IngestLimits:
    return IngestLimits(
        stale_after=timedelta(seconds=settings.sync_stale_after_seconds),
        resend_after=timedelta(seconds=settings.sync_resend_after_seconds),
        topic_max_studies=settings.topic_max_studies,
        catalog_max_studies=settings.catalog_max_studies,
        backfill_max_ids=settings.backfill_max_ids,
        ids_per_request=settings.ctgov_ids_per_request,
        max_pages={
            "first_load": settings.sync_max_pages_first_load,
            "daily": settings.sync_max_pages_daily,
            "catalog": settings.sync_max_pages_catalog,
            "backfill": settings.sync_max_pages_backfill,
        },
        page_size=settings.ctgov_page_size,
    )


@dataclass(frozen=True, slots=True)
class Services:
    ingest: IngestService
    detector: ChangeDetector


@asynccontextmanager
async def build_services(settings: Settings) -> AsyncIterator[Services]:
    """The services with their adapters, for one invocation (its own event loop)."""
    async with httpx.AsyncClient(timeout=settings.ctgov_timeout_seconds) as client:
        source = ClinicalTrialsGovSource(
            client,
            base_url=settings.ctgov_base_url,
            page_size=settings.ctgov_page_size,
            max_attempts=settings.ctgov_max_attempts,
            retry_budget_seconds=settings.ctgov_retry_budget_seconds,
        )
        sqs = boto3.client("sqs")
        queue = SqsIngestQueue(sqs, settings.ingest_queue_url)
        ingest = IngestService(
            source,
            SqlSyncRepository(
                get_session_factory(),
                max_attempts=settings.sync_max_attempts,
                max_backoff=timedelta(days=settings.sync_max_backoff_days),
            ),
            queue,
            limits(settings),
            catalog_auto_start=settings.catalog_auto_start,
        )
        detector = ChangeDetector(
            SqlChangeRepository(get_session_factory()),
            queue,
            SqsExplainQueue(sqs, settings.explain_queue_url),
            batch_size=settings.detect_batch_size,
        )
        yield Services(ingest, detector)


async def handle_record(
    record: dict[str, Any], services: Services, *, max_receive_count: int
) -> bool:
    """True when the message is done with, False to have it delivered again."""
    fields: dict[str, Any] = {"message_id": record.get("messageId")}
    run_id = (record.get("messageAttributes") or {}).get("sync_run_id", {}).get("stringValue")
    if run_id:
        fields["sync_run_id"] = run_id
    try:
        message = decode(record["body"])
    except (KeyError, ValueError):
        logger.error("Malformed ingest message: left for the DLQ", exc_info=True, extra=fields)
        return False
    service = services.ingest
    try:
        if isinstance(message, PageTask):
            fields |= {"sync_run_id": str(message.sync_run_id), "page_seq": message.page_seq}
            await service.handle_page(message)
        elif message.kind == "plan_daily":
            await service.plan_daily()
        elif message.kind == "detect_changes":
            await services.detector.detect()
        else:
            await service.start_catalog()
    except TrialSourceUnavailable as exc:
        logger.warning(
            "Source unavailable: message will be delivered again",
            extra={**fields, "kind": _kind(message), "error": str(exc)},
        )
        error: Exception = exc
    except Exception as exc:
        logger.error(
            "Ingest message failed: it will be delivered again",
            exc_info=True,
            extra={**fields, "kind": _kind(message)},
        )
        error = exc
    else:
        return True
    if isinstance(message, PageTask) and _last_delivery(record, max_receive_count, fields):
        try:
            await service.abandon_page(message, f"{type(error).__name__}: {error}")
        except Exception:
            logger.error(
                "Could not fail the run of a page on its last delivery",
                exc_info=True,
                extra=fields,
            )
    return False


def _last_delivery(record: dict[str, Any], max_receive_count: int, fields: dict[str, Any]) -> bool:
    count = (record.get("attributes") or {}).get("ApproximateReceiveCount")
    if count is None:
        logger.warning(
            "No ApproximateReceiveCount on the message: last delivery unknown", extra=fields
        )
        return False
    return int(count) >= max_receive_count


def _kind(message: PageTask | Command) -> str:
    return "page" if isinstance(message, PageTask) else message.kind


async def handle_batch(
    event: dict[str, Any], services: Services, *, max_receive_count: int
) -> BatchResponse:
    failures = []
    for record in event.get("Records", []):
        if not await handle_record(record, services, max_receive_count=max_receive_count):
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}


async def run(event: dict[str, Any]) -> BatchResponse:
    settings = get_settings()
    async with build_services(settings) as services:
        return await handle_batch(
            event, services, max_receive_count=settings.ingest_max_receive_count
        )


def handler(event: dict[str, Any], context: Any) -> BatchResponse:
    return asyncio.run(run(event))
