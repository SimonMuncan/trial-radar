"""The ingest dead-letter queue, for operators (make dlq, make dlq-redrive).

A message lands here after maxReceiveCount failed deliveries. Peeking shows
only what identifies it (its kind and sync_run_id), never the body. Redriving
moves every message back to the ingest queue.

What a redrive achieves: a command (plan_daily, start_catalog) runs again. A
page whose run was failed on its last delivery is acked as not running, so the
run is not resumed by a redrive; the daily plan starts what is still due (a
topic's first load, the daily run since its watermark, a backfill of the IDs a
failed backfill put back).

Synchronous: a command-line tool, not on the event loop.
"""

from dataclasses import dataclass
from typing import Any

from trialradar.clients.ingest_queue import decode
from trialradar.clients.ports import PageTask

# A peeked message stays invisible this long at most; it is released at once.
PEEK_VISIBILITY_SECONDS = 30
REDRIVE_VISIBILITY_SECONDS = 60
BATCH = 10  # SQS maximum per receive and per batch call


@dataclass(frozen=True, slots=True)
class DeadLetter:
    kind: str  # page, plan_daily, start_catalog, or malformed
    sync_run_id: str | None


def describe(body: str, attributes: dict[str, Any]) -> DeadLetter:
    """What identifies a dead letter; its body is not kept."""
    run_id = (attributes.get("sync_run_id") or {}).get("StringValue")
    try:
        message = decode(body)
    except ValueError:
        return DeadLetter("malformed", run_id)
    if isinstance(message, PageTask):
        return DeadLetter("page", str(message.sync_run_id))
    return DeadLetter(message.kind, None)


def _sendable(attributes: dict[str, Any]) -> dict[str, Any]:
    """Message attributes as received, in the shape send_message takes."""
    return {
        name: {k: v for k, v in value.items() if k in ("DataType", "StringValue", "BinaryValue")}
        for name, value in attributes.items()
    }


class SqsDeadLetters:
    def __init__(self, client: Any, dlq_url: str, ingest_url: str) -> None:
        if not dlq_url or not ingest_url:
            raise ValueError("dead-letter and ingest queue URLs are required (make infra)")
        self._sqs = client
        self._dlq = dlq_url
        self._ingest = ingest_url

    def depth(self) -> int:
        """Messages in the DLQ, visible or not."""
        attrs = self._sqs.get_queue_attributes(
            QueueUrl=self._dlq,
            AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
        )["Attributes"]
        return int(attrs["ApproximateNumberOfMessages"]) + int(
            attrs["ApproximateNumberOfMessagesNotVisible"]
        )

    def peek(self, limit: int = 100) -> list[DeadLetter]:
        """Up to `limit` messages, described without their bodies; all are
        made visible again before returning."""
        found: dict[str, DeadLetter] = {}
        handles: dict[str, str] = {}
        while len(found) < limit:
            messages = self._receive(PEEK_VISIBILITY_SECONDS)
            if not messages:
                break
            for message in messages:
                found.setdefault(
                    message["MessageId"],
                    describe(message["Body"], message.get("MessageAttributes") or {}),
                )
                handles[message["MessageId"]] = message["ReceiptHandle"]
        entries = [
            {"Id": str(i), "ReceiptHandle": handle, "VisibilityTimeout": 0}
            for i, handle in enumerate(handles.values())
        ]
        for start in range(0, len(entries), BATCH):
            self._sqs.change_message_visibility_batch(
                QueueUrl=self._dlq, Entries=entries[start : start + BATCH]
            )
        return list(found.values())[:limit]

    def redrive(self) -> int:
        """Move every message back to the ingest queue; returns how many. A
        message is deleted only after it was sent: an interruption can send
        one twice, which the ingest service treats as a duplicate."""
        moved = 0
        while messages := self._receive(REDRIVE_VISIBILITY_SECONDS):
            for message in messages:
                sent: dict[str, Any] = {"QueueUrl": self._ingest, "MessageBody": message["Body"]}
                if message.get("MessageAttributes"):
                    sent["MessageAttributes"] = _sendable(message["MessageAttributes"])
                self._sqs.send_message(**sent)
                self._sqs.delete_message(QueueUrl=self._dlq, ReceiptHandle=message["ReceiptHandle"])
                moved += 1
        return moved

    def _receive(self, visibility: int) -> list[dict[str, Any]]:
        messages: list[dict[str, Any]] = self._sqs.receive_message(
            QueueUrl=self._dlq,
            MaxNumberOfMessages=BATCH,
            VisibilityTimeout=visibility,
            WaitTimeSeconds=1,
            MessageAttributeNames=["All"],
        ).get("Messages", [])
        return messages
