"""Lambda entry point for ingestion: consumes the ingest queue (page messages
and the daily plan message from EventBridge Scheduler) and calls IngestService.

Wired with its adapters (ClinicalTrials.gov, Postgres, SQS) in phase 1 step 6.
"""

from typing import Any


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    raise NotImplementedError("the ingest Lambda is wired in phase 1 step 6")
