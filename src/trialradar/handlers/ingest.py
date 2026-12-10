"""Lambda entry point for ingestion, triggered by the ingest queue (SQS).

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

The handler never raises, so one bad message never fails the others. Message
bodies are not logged; a run appears as its sync_run_id.
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import boto3
import httpx

from trialradar.clients.clinicaltrials import ClinicalTrialsGovSource
from trialradar.clients.ingest_queue import Command, SqsIngestQueue, decode
from trialradar.clients.ports import PageTask, TrialSourceUnavailable
from trialradar.config import Settings, get_settings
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
    )


@asynccontextmanager
async def build_service(settings: Settings) -> AsyncIterator[IngestService]:
    """The service with its adapters, for one invocation (its own event loop)."""
    async with httpx.AsyncClient(timeout=settings.ctgov_timeout_seconds) as client:
        source = ClinicalTrialsGovSource(
            client,
            base_url=settings.ctgov_base_url,
            page_size=settings.ctgov_page_size,
            max_attempts=settings.ctgov_max_attempts,
            retry_budget_seconds=settings.ctgov_retry_budget_seconds,
        )
        queue = SqsIngestQueue(boto3.client("sqs"), settings.ingest_queue_url)
        yield IngestService(
            source,
            SqlSyncRepository(get_session_factory()),
            queue,
            limits(settings),
            catalog_auto_start=settings.catalog_auto_start,
        )


async def handle_record(record: dict[str, Any], service: IngestService) -> bool:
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
    try:
        if isinstance(message, PageTask):
            fields |= {"sync_run_id": str(message.sync_run_id), "page_seq": message.page_seq}
            await service.handle_page(message)
        elif message.kind == "plan_daily":
            await service.plan_daily()
        else:
            await service.start_catalog()
    except TrialSourceUnavailable as exc:
        logger.warning(
            "Source unavailable: message will be delivered again",
            extra={**fields, "kind": _kind(message), "error": str(exc)},
        )
        return False
    except Exception:
        logger.error(
            "Ingest message failed: it will be delivered again",
            exc_info=True,
            extra={**fields, "kind": _kind(message)},
        )
        return False
    return True


def _kind(message: PageTask | Command) -> str:
    return "page" if isinstance(message, PageTask) else message.kind


async def handle_batch(event: dict[str, Any], service: IngestService) -> BatchResponse:
    failures = []
    for record in event.get("Records", []):
        if not await handle_record(record, service):
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}


async def run(event: dict[str, Any]) -> BatchResponse:
    async with build_service(get_settings()) as service:
        return await handle_batch(event, service)


def handler(event: dict[str, Any], context: Any) -> BatchResponse:
    return asyncio.run(run(event))
