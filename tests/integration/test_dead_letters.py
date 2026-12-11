"""SqsDeadLetters (make dlq, make dlq-redrive) against SQS on Floci, with
throwaway queues."""

import dataclasses
import uuid
from collections.abc import Iterator
from typing import Any

import boto3
import pytest

from trialradar.clients.dead_letters import DeadLetter, SqsDeadLetters
from trialradar.clients.ingest_queue import Command, attributes, encode
from trialradar.clients.ports import PageTask

pytestmark = pytest.mark.integration

RUN = uuid.UUID("6f1c2b1e-8a0e-4f43-9d55-1c7f5a3c2b10")


@pytest.fixture
def queues() -> Iterator[tuple[Any, str, str]]:
    sqs = boto3.client("sqs")
    suffix = uuid.uuid4().hex[:8]
    dlq = sqs.create_queue(QueueName=f"test-dlq-{suffix}")["QueueUrl"]
    ingest = sqs.create_queue(QueueName=f"test-ingest-{suffix}")["QueueUrl"]
    yield sqs, dlq, ingest
    sqs.delete_queue(QueueUrl=dlq)
    sqs.delete_queue(QueueUrl=ingest)


def dead_letter_three(sqs: Any, dlq: str) -> None:
    page = PageTask(RUN, 4)
    sqs.send_message(QueueUrl=dlq, MessageBody=encode(page), MessageAttributes=attributes(page))
    sqs.send_message(QueueUrl=dlq, MessageBody=encode(Command("plan_daily")))
    sqs.send_message(QueueUrl=dlq, MessageBody='{"Records": [{"s3": "secret body"}]}')


def test_peek_shows_kinds_and_runs_and_leaves_the_messages(
    queues: tuple[Any, str, str],
) -> None:
    sqs, dlq, ingest = queues
    dead_letter_three(sqs, dlq)
    letters = SqsDeadLetters(sqs, dlq, ingest)

    first = letters.peek()
    again = letters.peek()

    expected = {
        DeadLetter("page", str(RUN)),
        DeadLetter("plan_daily", None),
        DeadLetter("malformed", None),
    }
    assert set(first) == set(again) == expected, "peeked messages are released at once"
    assert letters.depth() == 3
    # Only these two fields exist: a body can't be shown.
    assert [f.name for f in dataclasses.fields(DeadLetter)] == ["kind", "sync_run_id"]


def test_redrive_moves_every_message_back_with_its_attributes(
    queues: tuple[Any, str, str],
) -> None:
    sqs, dlq, ingest = queues
    dead_letter_three(sqs, dlq)
    letters = SqsDeadLetters(sqs, dlq, ingest)

    moved = letters.redrive()

    assert moved == 3
    assert letters.depth() == 0
    received: list[dict[str, Any]] = []
    while batch := sqs.receive_message(
        QueueUrl=ingest, MaxNumberOfMessages=10, WaitTimeSeconds=1, MessageAttributeNames=["All"]
    ).get("Messages", []):
        received += batch
    assert sorted(m["Body"] for m in received) == sorted(
        [
            encode(PageTask(RUN, 4)),
            encode(Command("plan_daily")),
            '{"Records": [{"s3": "secret body"}]}',
        ]
    )
    (page,) = [m for m in received if "MessageAttributes" in m]
    assert page["MessageAttributes"]["sync_run_id"]["StringValue"] == str(RUN)
