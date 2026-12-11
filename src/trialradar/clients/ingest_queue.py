"""The ingest queue on SQS: its message format and the IngestQueue adapter.

Messages (JSON bodies):
- {"kind": "page", "sync_run_id": "<uuid>", "page_seq": <int>}: one page of a
  run (IngestService.handle_page). The run id also travels as the message
  attribute `sync_run_id`, so it can be read without parsing the body.
- {"kind": "plan_daily"}: the daily plan, sent by EventBridge Scheduler and by
  `make plan`.
- {"kind": "start_catalog"}: a catalog run started by hand (`make catalog`).
- {"kind": "detect_changes"}: a change detection sweep (ChangeDetector.detect),
  sent when a run finishes with new versions, by the daily plan and by a
  sweep whose batch was full.

decode is strict: anything else raises ValueError, and the handler reports
the message as failed, so a malformed message ends up in the DLQ for
inspection instead of being dropped.
"""

import asyncio
import json
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from trialradar.clients.ports import PageTask

if TYPE_CHECKING:
    from types_boto3_sqs import SQSClient


@dataclass(frozen=True, slots=True)
class Command:
    """A message that is not a page: what to start."""

    kind: Literal["plan_daily", "start_catalog", "detect_changes"]


IngestMessage = PageTask | Command
COMMANDS = ("plan_daily", "start_catalog", "detect_changes")


def encode(message: IngestMessage) -> str:
    if isinstance(message, PageTask):
        return json.dumps(
            {"kind": "page", "sync_run_id": str(message.sync_run_id), "page_seq": message.page_seq}
        )
    return json.dumps({"kind": message.kind})


def decode(body: str) -> IngestMessage:
    try:
        value: Any = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError("not JSON") from exc
    if not isinstance(value, dict):
        raise ValueError("not a JSON object")
    kind = value.get("kind")
    if kind in COMMANDS and set(value) == {"kind"}:
        return Command(kind)
    if kind == "page" and set(value) == {"kind", "sync_run_id", "page_seq"}:
        page_seq = value["page_seq"]
        if not isinstance(page_seq, int) or isinstance(page_seq, bool) or page_seq < 0:
            raise ValueError("page_seq must be a non-negative integer")
        if not isinstance(value["sync_run_id"], str):
            raise ValueError("sync_run_id must be a string")
        return PageTask(sync_run_id=uuid.UUID(value["sync_run_id"]), page_seq=page_seq)
    raise ValueError(f"not an ingest message (kind {kind!r})")


def attributes(message: IngestMessage) -> dict[str, Any]:
    """SQS message attributes: the run id of a page, for tracing."""
    if isinstance(message, PageTask):
        return {"sync_run_id": {"DataType": "String", "StringValue": str(message.sync_run_id)}}
    return {}


class SqsIngestQueue:
    """IngestQueue on SQS. boto3 is synchronous: calls run in a worker thread."""

    def __init__(self, client: "SQSClient", queue_url: str) -> None:
        if not queue_url:
            raise ValueError("ingest_queue_url is not set")
        self._client = client
        self._url = queue_url

    async def send_page(self, task: PageTask) -> None:
        await self.send(task)

    async def request_detection(self) -> None:
        await self.send(Command("detect_changes"))

    async def send(self, message: IngestMessage) -> None:
        await asyncio.to_thread(
            self._client.send_message,
            QueueUrl=self._url,
            MessageBody=encode(message),
            MessageAttributes=attributes(message),
        )
