"""The ingest Lambda handler: each SQS record is acked or reported as a batch
item failure; nothing raises."""

import json
import logging
import uuid
from typing import Any

import pytest

from trialradar.clients.ingest_queue import Command, encode
from trialradar.clients.ports import PageTask, TrialSourceUnavailable
from trialradar.config import Settings
from trialradar.handlers.ingest import Services, handle_batch, limits

RUN = uuid.UUID("6f1c2b1e-8a0e-4f43-9d55-1c7f5a3c2b10")
MAX_RECEIVES = 5


class FakeService:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls: list[Any] = []
        self.abandoned = []

    async def _call(self, what: Any) -> None:
        self.calls.append(what)
        if self.error:
            raise self.error

    async def handle_page(self, task: PageTask) -> None:
        await self._call(task)

    async def plan_daily(self) -> None:
        await self._call("plan_daily")

    async def start_catalog(self) -> None:
        await self._call("start_catalog")

    async def detect(self) -> None:
        await self._call("detect_changes")

    async def abandon_page(self, task: PageTask, error: str) -> bool:
        self.abandoned.append((task, error))
        if self.abandon_error:
            raise self.abandon_error
        return True

    abandoned: list[tuple[PageTask, str]]
    abandon_error: Exception | None = None


def record(
    body: str, message_id: str = "m-1", run_id: str | None = None, receive_count: int | None = 1
) -> dict[str, Any]:
    rec: dict[str, Any] = {"messageId": message_id, "body": body, "messageAttributes": {}}
    if receive_count is not None:
        rec["attributes"] = {"ApproximateReceiveCount": str(receive_count)}
    if run_id:
        rec["messageAttributes"]["sync_run_id"] = {"dataType": "String", "stringValue": run_id}
    return rec


async def batch(service: FakeService, *records: dict[str, Any]) -> dict[str, Any]:
    return await handle_batch(
        {"Records": list(records)},
        Services(service, service),  # type: ignore[arg-type]
        max_receive_count=MAX_RECEIVES,
    )


@pytest.mark.parametrize(
    ("message", "call"),
    [
        (PageTask(RUN, 4), PageTask(RUN, 4)),
        (Command("plan_daily"), "plan_daily"),
        (Command("start_catalog"), "start_catalog"),
        (Command("detect_changes"), "detect_changes"),
    ],
)
async def test_each_message_kind_reaches_its_service_call_and_is_acked(
    message: PageTask | Command, call: Any
) -> None:
    service = FakeService()

    response = await batch(service, record(encode(message)))

    assert service.calls == [call]
    assert response == {"batchItemFailures": []}


async def test_an_unavailable_source_is_a_warning_and_a_retry(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service = FakeService(TrialSourceUnavailable("after 3 attempt(s): HTTP 503"))

    with caplog.at_level(logging.INFO, "trialradar.handlers"):
        response = await batch(service, record(encode(PageTask(RUN, 1)), run_id=str(RUN)))

    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    (warning,) = caplog.records
    assert warning.levelno == logging.WARNING
    assert (warning.sync_run_id, warning.page_seq) == (str(RUN), 1)  # type: ignore[attr-defined]


async def test_an_unexpected_error_is_logged_with_its_trace_and_retried(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service = FakeService(RuntimeError("database went away"))

    with caplog.at_level(logging.INFO, "trialradar.handlers"):
        response = await batch(service, record(encode(Command("plan_daily"))))

    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    (error,) = caplog.records
    assert error.levelno == logging.ERROR
    assert error.exc_info is not None and error.exc_info[0] is RuntimeError
    assert error.kind == "plan_daily"  # type: ignore[attr-defined]


async def test_a_malformed_message_is_an_error_left_for_the_dlq(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service = FakeService()

    with caplog.at_level(logging.INFO, "trialradar.handlers"):
        response = await batch(service, record('{"kind": "explain", "secret": "body"}'))

    assert service.calls == []
    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    (error,) = caplog.records
    assert error.levelno == logging.ERROR and error.exc_info is not None
    assert "secret" not in json.dumps({k: str(v) for k, v in vars(error).items()})


async def test_one_failed_record_does_not_fail_the_others() -> None:
    service = FakeService()

    response = await batch(
        service, record("garbage", "m-1"), record(encode(Command("plan_daily")), "m-2")
    )

    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    assert service.calls == ["plan_daily"]


def test_limits_come_from_the_settings() -> None:
    settings = Settings(_env_file=None)

    built = limits(settings)

    assert built.stale_after.total_seconds() == settings.sync_stale_after_seconds
    assert built.ids_per_request == 400
    assert dict(built.max_pages) == {
        "first_load": 60,
        "daily": 60,
        "catalog": 1_400,
        "backfill": 50,
    }


# Poison pages


class Permanent(Exception):
    pass


@pytest.mark.parametrize(
    "error", [Permanent("number of query arguments"), TrialSourceUnavailable("HTTP 503")]
)
async def test_a_page_failing_on_its_last_delivery_fails_its_run(error: Exception) -> None:
    service = FakeService(error)

    response = await batch(service, record(encode(PageTask(RUN, 3)), receive_count=MAX_RECEIVES))

    # Still reported: the message goes on to the DLQ.
    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    assert service.abandoned == [(PageTask(RUN, 3), f"{type(error).__name__}: {error}")]


@pytest.mark.parametrize("receive_count", [1, MAX_RECEIVES - 1])
async def test_a_page_failing_on_an_earlier_delivery_keeps_its_run(receive_count: int) -> None:
    service = FakeService(Permanent("boom"))

    response = await batch(service, record(encode(PageTask(RUN, 3)), receive_count=receive_count))

    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    assert service.abandoned == []


async def test_a_command_failing_on_its_last_delivery_has_no_run_to_fail() -> None:
    service = FakeService(Permanent("boom"))

    await batch(service, record(encode(Command("plan_daily")), receive_count=MAX_RECEIVES))

    assert service.abandoned == []


async def test_a_message_without_a_receive_count_is_never_taken_for_the_last(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service = FakeService(Permanent("boom"))

    with caplog.at_level(logging.WARNING, "trialradar.handlers"):
        await batch(service, record(encode(PageTask(RUN, 3)), receive_count=None))

    assert service.abandoned == []
    assert "No ApproximateReceiveCount" in caplog.text


async def test_failing_to_fail_the_run_is_logged_and_the_message_still_reported(
    caplog: pytest.LogCaptureFixture,
) -> None:
    service = FakeService(Permanent("boom"))
    service.abandon_error = RuntimeError("database down")

    with caplog.at_level(logging.ERROR, "trialradar.handlers"):
        response = await batch(
            service, record(encode(PageTask(RUN, 3)), receive_count=MAX_RECEIVES)
        )

    assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
    assert "Could not fail the run" in caplog.text
