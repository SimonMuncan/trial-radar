"""Full-size pages through save_page and save_catalog_page against Postgres.

asyncpg refuses statements with more than 32,767 bind parameters. Measured on
7,383 stored trials (2026-12): 12 trial-topic links per trial on average, 46
at the 99th percentile, 415 at most; trials of a broad topic such as Vasculitis
average 38, so its page of 847 trials had ~32,000 links. Every statement must
send lists as arrays, never as one parameter per value.
"""

import copy
import json
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import KeepRule, TrialQuery
from trialradar.db.models import CatalogTopic, PendingFetch, SyncRunTrial, Trial, TrialTopic
from trialradar.db.sync import SqlSyncRepository
from trialradar.domain.versioning import catalog_entry, snapshot

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov" / "NCT00650767.json"
FAR_PAST = datetime(2000, 1, 1, tzinfo=UTC)
# Far below 32,767: a statement's parameters must not grow with the page.
MAX_PARAMETERS = 50


def study(index: int, topics: int) -> dict[str, Any]:
    """A fixture study with its own NCT ID and `topics` condition terms."""
    loaded: dict[str, Any] = json.loads(FIXTURE.read_text())
    copied = copy.deepcopy(loaded)
    copied["protocolSection"]["identificationModule"]["nctId"] = f"NCT{index:08d}"
    copied["protocolSection"]["identificationModule"]["briefTitle"] = f"Trial {index}"
    copied["derivedSection"]["conditionBrowseModule"] = {
        "meshes": [{"id": f"D{t:06d}", "term": f"Term {t}"} for t in range(topics)],
        "ancestors": [],
    }
    return copied


def realistic_page() -> list[dict[str, Any]]:
    """A full page of a broad topic: 1,000 trials averaging ~38 topics, every
    100th one with 415 (the largest measured): ~41,000 links in all."""
    return [study(i, 415 if i % 100 == 0 else 30 + i % 17) for i in range(1, 1_001)]


@pytest.fixture
async def repo(session_factory: Factory) -> AsyncIterator[SqlSyncRepository]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.execute(text("INSERT INTO topics (mesh_id, term) VALUES ('D000001', 'T')"))
        await session.commit()
    yield SqlSyncRepository(session_factory)


@contextmanager
def parameter_counts(factory: Factory) -> Iterator[list[int]]:
    """The number of bind parameters of every statement executed meanwhile."""
    engine = factory.kw["bind"].sync_engine
    counts: list[int] = []

    def record(_conn: Any, _cursor: Any, _stmt: str, params: Any, _ctx: Any, _many: bool) -> None:
        counts.append(len(params) if params else 0)

    event.listen(engine, "before_cursor_execute", record)
    try:
        yield counts
    finally:
        event.remove(engine, "before_cursor_execute", record)


async def count(factory: Factory, model: Any) -> int:
    async with factory() as session:
        return await session.scalar(select(func.count()).select_from(model)) or 0


async def test_a_page_with_more_links_than_parameters_allowed_is_stored(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    """The Vasculitis page that failed: 847 trials, more than 16,384 links."""
    studies = [study(i, 400) for i in range(1, 51)]  # 20,000 links
    run = await repo.start_run("first_load", "D000001", TrialQuery(mesh_id="D000001"), FAR_PAST)

    result = await repo.save_page(
        run.id,
        0,
        [snapshot(s) for s in studies],
        next_page_token=None,
        total_count=50,
        keep=KeepRule.ALL,
    )

    assert result.applied and result.stored == 50
    assert await count(session_factory, TrialTopic) == 20_000


async def test_a_full_page_keeps_every_statement_to_a_few_parameters(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    page = [snapshot(s) for s in realistic_page()]
    links = sum(len(s.topic_ids) for s in page)
    run = await repo.start_run("first_load", "D000001", TrialQuery(mesh_id="D000001"), FAR_PAST)
    again = await repo.start_run("daily", None, TrialQuery(), FAR_PAST)

    with parameter_counts(session_factory) as counts:
        first = await repo.save_page(
            run.id, 0, page, next_page_token="t1", total_count=2_000, keep=KeepRule.ALL
        )
        # The same trials again: the update path (locks, facts, topics).
        second = await repo.save_page(
            again.id,
            0,
            page,
            next_page_token=None,
            total_count=1_000,
            keep=KeepRule.FOLLOWED_OR_TRACKED,
        )

    assert links > 32_767  # more links than asyncpg allows parameters
    assert (first.stored, first.new_versions) == (1_000, 1_000)
    assert (second.stored, second.new_versions) == (1_000, 0)
    assert await count(session_factory, Trial) == 1_000
    assert await count(session_factory, TrialTopic) == links
    assert max(counts) <= MAX_PARAMETERS, sorted(counts)[-5:]


async def test_a_full_catalog_page_keeps_every_statement_to_a_few_parameters(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    studies = realistic_page()
    # Half the page is tracked with other topics: queued as drift.
    tracked = [snapshot(study(i, 3)) for i in range(1, 501)]
    load = await repo.start_run("first_load", "D000001", TrialQuery(mesh_id="D000001"), FAR_PAST)
    await repo.save_page(
        load.id, 0, tracked, next_page_token=None, total_count=500, keep=KeepRule.ALL
    )
    catalog = await repo.start_run("catalog", None, TrialQuery(), FAR_PAST)

    with parameter_counts(session_factory) as counts:
        result = await repo.save_catalog_page(
            catalog.id,
            0,
            [catalog_entry(s) for s in studies],
            next_page_token="t1",
            total_count=2_000,
        )

    assert (result.applied, result.first_seen, result.drifted) == (True, 1_000, 500)
    assert await count(session_factory, SyncRunTrial) == 1_000
    assert await count(session_factory, CatalogTopic) == 415
    assert await count(session_factory, PendingFetch) == 500
    assert max(counts) <= MAX_PARAMETERS, sorted(counts)[-5:]


async def test_a_large_backfill_is_queued_and_taken_in_one_statement_each(
    repo: SqlSyncRepository, session_factory: Factory
) -> None:
    """A failed backfill puts all its IDs back; the next one takes them."""
    ids = tuple(f"NCT{i:08d}" for i in range(1, 40_001))
    backfill = await repo.start_run("backfill", None, TrialQuery(nct_ids=ids), FAR_PAST)

    with parameter_counts(session_factory) as counts:
        await repo.fail_run(backfill.id, "test")
        retaken = await repo.start_backfill(FAR_PAST, max_ids=40_000)

    assert retaken is not None
    assert len(retaken.query.nct_ids) == 40_000
    assert max(counts) <= MAX_PARAMETERS, sorted(counts)[-5:]
