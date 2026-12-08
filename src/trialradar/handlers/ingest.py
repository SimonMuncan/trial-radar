"""Lambda entry point for ingestion, triggered by EventBridge Scheduler."""

import asyncio
from typing import Any

from trialradar.ingest.service import IngestService


def build_service() -> IngestService:
    """Wire the service with its adapters. Implemented with the ClinicalTrials.gov adapter."""
    raise NotImplementedError


async def run() -> dict[str, int]:
    result = await build_service().run()
    return {
        "fetched": result.fetched,
        "new_versions": result.new_versions,
        "reenqueued": result.reenqueued,
    }


def handler(event: dict[str, Any], context: Any) -> dict[str, int]:
    return asyncio.run(run())
