"""The explain queue on SQS: one {"change_id": <int>} message per significant
trial change, consumed by the explain Lambda.

decode is strict, like the ingest queue's: anything else raises ValueError so
a malformed message ends up in the DLQ instead of being dropped.
"""

import asyncio
import json
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from types_boto3_sqs import SQSClient

# SendMessageBatch takes at most 10 entries.
BATCH = 10


def encode(change_id: int) -> str:
    return json.dumps({"change_id": change_id})


def decode(body: str) -> int:
    try:
        value: Any = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError("not JSON") from exc
    if not isinstance(value, dict) or set(value) != {"change_id"}:
        raise ValueError("not an explain message")
    change_id = value["change_id"]
    if not isinstance(change_id, int) or isinstance(change_id, bool) or change_id < 1:
        raise ValueError("change_id must be a positive integer")
    return change_id


class SqsExplainQueue:
    """ExplainQueue on SQS. boto3 is synchronous: calls run in a worker thread."""

    def __init__(self, client: "SQSClient", queue_url: str) -> None:
        if not queue_url:
            raise ValueError("explain_queue_url is not set")
        self._client = client
        self._url = queue_url

    async def send_explanations(self, change_ids: Sequence[int]) -> None:
        for start in range(0, len(change_ids), BATCH):
            chunk = change_ids[start : start + BATCH]
            response = await asyncio.to_thread(
                self._client.send_message_batch,
                QueueUrl=self._url,
                Entries=[{"Id": str(i), "MessageBody": encode(i)} for i in chunk],
            )
            if failed := response.get("Failed"):
                raise RuntimeError(f"{len(failed)} explain messages not sent")
