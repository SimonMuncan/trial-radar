import asyncio
import json
from typing import Any

from trialradar.handlers.summary import handle_batch


class FakeSummaryService:
    def __init__(self, failing: set[str]) -> None:
        self.failing = failing
        self.processed: list[tuple[str, int]] = []
        self.in_flight = 0
        self.max_in_flight = 0

    async def process(self, nct_id: str, version: int) -> None:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        await asyncio.sleep(0.01)
        self.in_flight -= 1
        if nct_id in self.failing:
            raise RuntimeError("boom")
        self.processed.append((nct_id, version))


def _record(message_id: str, body: Any) -> dict[str, str]:
    return {"messageId": message_id, "body": json.dumps(body)}


async def test_only_failed_messages_are_reported() -> None:
    service = FakeSummaryService(failing={"NCT00000002"})
    event = {
        "Records": [
            _record("m1", {"nct_id": "NCT00000001", "version": 1}),
            _record("m2", {"nct_id": "NCT00000002", "version": 3}),
            _record("m3", {"nct_id": "NCT00000003", "version": 2}),
        ]
    }

    result = await handle_batch(event, service)  # type: ignore[arg-type]

    assert result == {"batchItemFailures": [{"itemIdentifier": "m2"}]}
    assert sorted(service.processed) == [("NCT00000001", 1), ("NCT00000003", 2)]


async def test_malformed_message_is_reported_not_raised() -> None:
    service = FakeSummaryService(failing=set())
    event = {"Records": [{"messageId": "m1", "body": "not json"}]}

    result = await handle_batch(event, service)  # type: ignore[arg-type]

    assert result == {"batchItemFailures": [{"itemIdentifier": "m1"}]}


async def test_messages_run_concurrently_within_the_limit() -> None:
    service = FakeSummaryService(failing=set())
    event = {
        "Records": [_record(f"m{i}", {"nct_id": f"NCT{i:08d}", "version": 1}) for i in range(12)]
    }

    await handle_batch(event, service)  # type: ignore[arg-type]

    assert 1 < service.max_in_flight <= 5
