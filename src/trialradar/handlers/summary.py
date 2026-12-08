"""Lambda entry point for AI processing, triggered by the SQS summary queue.

Messages in a batch are processed concurrently (bounded), and the handler uses
partial batch responses so only failed messages return to the queue. Requires
`function_response_types = ["ReportBatchItemFailures"]` on the event source mapping.
"""

import asyncio
import json
import logging
from typing import Any

from trialradar.summary.service import SummaryService

logger = logging.getLogger(__name__)

MAX_CONCURRENCY = 5

BatchResponse = dict[str, list[dict[str, str]]]


def build_service() -> SummaryService:
    """Wire the service with its adapters. Implemented with the Bedrock and S3 Vectors adapters."""
    raise NotImplementedError


async def handle_batch(event: dict[str, Any], service: SummaryService) -> BatchResponse:
    semaphore = asyncio.Semaphore(MAX_CONCURRENCY)

    async def process(record: dict[str, Any]) -> str | None:
        """Return the message id on failure, None on success."""
        message_id: str = record["messageId"]
        async with semaphore:
            try:
                body = json.loads(record["body"])
                await service.process(nct_id=body["nct_id"], version=int(body["version"]))
            except Exception:
                logger.exception("Summary task failed", extra={"message_id": message_id})
                return message_id
        return None

    results = await asyncio.gather(*(process(r) for r in event.get("Records", [])))
    return {"batchItemFailures": [{"itemIdentifier": mid} for mid in results if mid]}


def handler(event: dict[str, Any], context: Any) -> BatchResponse:
    return asyncio.run(handle_batch(event, build_service()))
