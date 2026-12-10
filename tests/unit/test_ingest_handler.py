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
from trialradar.handlers.ingest import handle_batch, limits

RUN = uuid.UUID("6f1c2b1e-8a0e-4f43-9d55-1c7f5a3c2b10")


class FakeService:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls: list[Any] = []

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


def record(body: str, message_id: str = "m-1", run_id: str | None = None) -> dict[str, Any]:
    rec: dict[str, Any] = {"messageId": message_id, "body": body, "messageAttributes": {}}
    if run_id:
        rec["messageAttributes"]["sync_run_id"] = {"dataType": "String", "stringValue": run_id}
    return rec


async def batch(service: FakeService, *records: dict[str, Any]) -> dict[str, Any]:
    return await handle_batch({"Records": list(records)}, service)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("message", "call"),
    [
        (PageTask(RUN, 4), PageTask(RUN, 4)),
        (Command("plan_daily"), "plan_daily"),
        (Command("start_catalog"), "start_catalog"),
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
