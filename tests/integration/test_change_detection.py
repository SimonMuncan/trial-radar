"""The change detection sweep against PostgreSQL (throwaway database)."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import date
from typing import Any

import pytest
from sqlalchemy import insert, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.changes import service as detection
from trialradar.changes.service import ChangeDetector
from trialradar.db.changes import SqlChangeRepository
from trialradar.db.models import Trial, TrialChange, TrialVersion

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]
UPDATED = date(2026, 12, 11)


class FakeQueues:
    def __init__(self) -> None:
        self.detections = 0
        self.explain: list[int] = []

    async def request_detection(self) -> None:
        self.detections += 1

    async def send_explanations(self, change_ids: Sequence[int]) -> None:
        self.explain.extend(change_ids)


def document(nct_id: str, status: str, summary: str = "A summary.") -> dict[str, Any]:
    return {
        "protocolSection": {
            "identificationModule": {"nctId": nct_id, "briefTitle": f"Trial {nct_id}"},
            "statusModule": {"overallStatus": status},
            "descriptionModule": {"briefSummary": summary},
        },
        "hasResults": False,
    }


async def add_trial(session_factory: Factory, nct_id: str, *documents: dict[str, Any]) -> None:
    async with session_factory() as session, session.begin():
        await session.execute(
            insert(Trial).values(
                nct_id=nct_id,
                current_version=len(documents),
                content_hash=f"h{len(documents)}",
                hash_version=1,
                last_update_posted=UPDATED,
            )
        )
        for version, data in enumerate(documents, start=1):
            await session.execute(
                insert(TrialVersion).values(
                    nct_id=nct_id, version=version, content_hash=f"h{version}", data=data
                )
            )


@pytest.fixture
async def repo(session_factory: Factory) -> AsyncIterator[SqlChangeRepository]:
    async with session_factory() as session, session.begin():
        await session.execute(text("TRUNCATE trials CASCADE"))
    yield SqlChangeRepository(session_factory)


async def rows(session_factory: Factory) -> list[TrialChange]:
    async with session_factory() as session:
        result = await session.scalars(
            select(TrialChange).order_by(TrialChange.nct_id, TrialChange.to_version)
        )
        return list(result)


async def test_a_sweep_stores_one_row_per_transition_and_is_idempotent(
    repo: SqlChangeRepository, session_factory: Factory
) -> None:
    # NCT1: 3 versions (terminated, then a summary edit); NCT2: 1 version.
    await add_trial(
        session_factory,
        "NCT00000001",
        document("NCT00000001", "RECRUITING"),
        document("NCT00000001", "TERMINATED"),
        document("NCT00000001", "TERMINATED", "Edited."),
    )
    await add_trial(session_factory, "NCT00000002", document("NCT00000002", "RECRUITING"))
    queues = FakeQueues()
    detector = ChangeDetector(repo, queues, queues, batch_size=10)

    result = await detector.detect()

    stored = await rows(session_factory)
    assert [(r.from_version, r.to_version, r.significant) for r in stored] == [
        (1, 2, True),
        (2, 3, False),
    ]
    terminated, edited = stored
    assert terminated.change_types == ["termination"]
    assert terminated.explain_status == "pending"
    assert terminated.template_text == (
        "Status changed from Recruiting to Terminated. No reason given."
    )
    assert terminated.source_updated_on is None  # version 2 is no longer current
    assert edited.source_updated_on == UPDATED
    assert edited.explain_status == "not_needed"
    assert edited.changes[0]["type"] == "other"
    assert edited.rules_version == 1
    assert queues.explain == [terminated.id]
    assert (result.stored, result.significant, result.more) == (2, 1, False)

    again = await detector.detect()

    assert (again.transitions, again.stored) == (0, 0)
    assert queues.explain == [terminated.id]


async def test_concurrent_sweeps_store_and_explain_each_transition_once(
    repo: SqlChangeRepository, session_factory: Factory
) -> None:
    for i in range(1, 21):
        nct_id = f"NCT{i:08}"
        await add_trial(
            session_factory,
            nct_id,
            document(nct_id, "RECRUITING"),
            document(nct_id, "COMPLETED"),
        )
    queues = FakeQueues()

    results = await asyncio.gather(
        *(ChangeDetector(repo, queues, queues, batch_size=50).detect() for _ in range(4))
    )

    stored = await rows(session_factory)
    assert len(stored) == 20
    assert sorted(queues.explain) == sorted(r.id for r in stored)
    assert sum(r.stored for r in results) == 20


async def test_a_classify_error_is_stored_and_the_batch_goes_on(
    repo: SqlChangeRepository,
    session_factory: Factory,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    for nct_id in ("NCT00000001", "NCT00000002"):
        await add_trial(
            session_factory, nct_id, document(nct_id, "RECRUITING"), document(nct_id, "COMPLETED")
        )
    real_diff = detection.diff_versions

    def failing_diff(prev: dict[str, Any], curr: dict[str, Any]) -> Any:
        if prev["protocolSection"]["identificationModule"]["nctId"] == "NCT00000001":
            raise KeyError("secret document text")
        return real_diff(prev, curr)

    monkeypatch.setattr(detection, "diff_versions", failing_diff)
    queues = FakeQueues()

    result = await ChangeDetector(repo, queues, queues, batch_size=10).detect()

    broken, fine = await rows(session_factory)
    assert broken.classify_error is not None and broken.classify_error.startswith("KeyError")
    assert (broken.significant, broken.changes, broken.explain_status) == (
        False,
        [],
        "not_needed",
    )
    assert fine.significant and queues.explain == [fine.id]
    assert result.errors == 1
    (error,) = [r for r in caplog.records if r.levelname == "ERROR"]
    assert "secret" not in error.getMessage() and not error.exc_info
    assert getattr(error, "error_type", None) == "KeyError"


async def test_a_full_batch_asks_for_the_next_sweep(
    repo: SqlChangeRepository, session_factory: Factory
) -> None:
    for i in range(1, 4):
        nct_id = f"NCT{i:08}"
        await add_trial(
            session_factory, nct_id, document(nct_id, "RECRUITING"), document(nct_id, "UNKNOWN")
        )
    queues = FakeQueues()
    detector = ChangeDetector(repo, queues, queues, batch_size=2)

    first = await detector.detect()
    second = await detector.detect()

    assert (first.stored, first.more, second.stored, second.more) == (2, True, 1, False)
    assert queues.detections == 1
    assert queues.explain == []  # a change to UNKNOWN is not significant
