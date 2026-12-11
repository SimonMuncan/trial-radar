"""The ingest queue's message format and its SQS adapter."""

import json
import uuid
from typing import Any

import pytest

from trialradar.clients.ingest_queue import (
    Command,
    SqsIngestQueue,
    attributes,
    decode,
    encode,
)
from trialradar.clients.ports import PageTask

RUN = uuid.UUID("6f1c2b1e-8a0e-4f43-9d55-1c7f5a3c2b10")


@pytest.mark.parametrize(
    "message",
    [PageTask(RUN, 0), PageTask(RUN, 41), Command("plan_daily"), Command("start_catalog")],
)
def test_messages_round_trip(message: PageTask | Command) -> None:
    assert decode(encode(message)) == message


def test_the_scheduler_body_is_a_plan_message() -> None:
    assert decode('{"kind": "plan_daily"}') == Command("plan_daily")


def test_a_page_carries_its_run_as_a_message_attribute() -> None:
    assert attributes(PageTask(RUN, 3)) == {
        "sync_run_id": {"DataType": "String", "StringValue": str(RUN)}
    }
    assert attributes(Command("plan_daily")) == {}


@pytest.mark.parametrize(
    "body",
    [
        "not json",
        "[]",
        '{"kind": "explain"}',
        '{"kind": "plan_daily", "extra": 1}',
        '{"kind": "page", "sync_run_id": "nope", "page_seq": 0}',
        f'{{"kind": "page", "sync_run_id": "{RUN}", "page_seq": -1}}',
        f'{{"kind": "page", "sync_run_id": "{RUN}", "page_seq": "1"}}',
        f'{{"kind": "page", "sync_run_id": "{RUN}", "page_seq": true}}',
        f'{{"kind": "page", "sync_run_id": "{RUN}"}}',
        '{"kind": "page", "sync_run_id": 5, "page_seq": 0}',
    ],
)
def test_anything_else_is_rejected(body: str) -> None:
    with pytest.raises(ValueError):
        decode(body)


class RecordingSqs:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def send_message(self, **kwargs: Any) -> dict[str, str]:
        self.sent.append(kwargs)
        return {"MessageId": "m-1"}


async def test_send_page_puts_body_and_attribute_on_the_queue() -> None:
    sqs = RecordingSqs()
    queue = SqsIngestQueue(sqs, "https://sqs.test/000/ingest")  # type: ignore[arg-type]

    await queue.send_page(PageTask(RUN, 2))

    (sent,) = sqs.sent
    assert sent["QueueUrl"] == "https://sqs.test/000/ingest"
    assert json.loads(sent["MessageBody"]) == {
        "kind": "page",
        "sync_run_id": str(RUN),
        "page_seq": 2,
    }
    assert sent["MessageAttributes"]["sync_run_id"]["StringValue"] == str(RUN)


def test_a_queue_without_url_is_a_configuration_error() -> None:
    with pytest.raises(ValueError, match="ingest_queue_url"):
        SqsIngestQueue(RecordingSqs(), "")  # type: ignore[arg-type]
