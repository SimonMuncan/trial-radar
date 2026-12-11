"""The migration chain against a real, empty Postgres database."""

import asyncio
from typing import Any

import pytest
from alembic import command
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from trialradar.db.migrate import alembic_config, upgrade

pytestmark = pytest.mark.integration

SCHEMA_QUERIES = {
    "tables": "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
    "AND tablename <> 'alembic_version'",
    "views": "SELECT viewname FROM pg_views WHERE schemaname = 'public'",
    "extensions": "SELECT extname FROM pg_extension WHERE extname <> 'plpgsql'",
    "triggers": "SELECT tgname FROM pg_trigger WHERE NOT tgisinternal",
    "set_updated_at": "SELECT proname FROM pg_proc WHERE proname = 'set_updated_at'",
}

USERS_REVISION = "011bd1730a07"
TOPICS_REVISION = "03ba460dbaf7"
NULLABLE_STATUS_REVISION = "f5e0e8659981"
FROZEN_QUERY_REVISION = "9b5c32b69bae"
DISTINCT_TRIALS_REVISION = "d23b0d905a35"

TOPICS = {
    "tables": {"users", "topics", "bundles", "bundle_topics", "user_topics", "user_bundles"},
    "views": {"followed_topics"},
    "extensions": {"pg_trgm"},
    "triggers": {"topics_set_updated_at", "bundles_set_updated_at"},
    "set_updated_at": {"set_updated_at"},
}

TRIALS = {
    **TOPICS,
    "tables": TOPICS["tables"] | {"trials", "trial_topics", "trial_versions", "sync_runs"},
    "triggers": TOPICS["triggers"] | {"trials_set_updated_at"},
}

DISTINCT_TRIALS = {**TRIALS, "tables": TRIALS["tables"] | {"sync_run_trials"}}

CATALOG = {
    **DISTINCT_TRIALS,
    "tables": DISTINCT_TRIALS["tables"] | {"catalog_topics", "pending_fetch"},
}

QUARANTINE = {**CATALOG, "tables": CATALOG["tables"] | {"quarantined_trials"}}
HEAD = {**QUARANTINE, "tables": QUARANTINE["tables"] | {"trial_changes"}}

USERS_ONLY = {
    "tables": {"users"},
    "views": set(),
    "extensions": set(),
    "triggers": set(),
    "set_updated_at": set(),
}


async def _schema(url: str) -> dict[str, set[str]]:
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            return {
                name: set((await connection.scalars(text(query))).all())
                for name, query in SCHEMA_QUERIES.items()
            }
    finally:
        await engine.dispose()


def schema(url: str) -> dict[str, set[str]]:
    return asyncio.run(_schema(url))


def test_upgrade_downgrade_upgrade_round_trip(empty_database_url: str) -> None:
    upgrade(empty_database_url)
    assert schema(empty_database_url) == HEAD

    command.downgrade(alembic_config(empty_database_url), "base")
    assert schema(empty_database_url) == {name: set() for name in SCHEMA_QUERIES}

    upgrade(empty_database_url)
    assert schema(empty_database_url) == HEAD


def test_each_revision_downgrades_only_its_own_objects(empty_database_url: str) -> None:
    upgrade(empty_database_url)
    config = alembic_config(empty_database_url)

    command.downgrade(config, DISTINCT_TRIALS_REVISION)
    assert schema(empty_database_url) == DISTINCT_TRIALS

    command.downgrade(config, FROZEN_QUERY_REVISION)
    assert schema(empty_database_url) == TRIALS

    command.downgrade(config, TOPICS_REVISION)
    assert schema(empty_database_url) == TOPICS

    command.downgrade(config, USERS_REVISION)
    assert schema(empty_database_url) == USERS_ONLY


async def _execute(url: str, *statements: str) -> list[Any]:
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        async with engine.begin() as connection:
            results = [await connection.execute(text(statement)) for statement in statements]
            return [row for row in results[-1]] if results[-1].returns_rows else []
    finally:
        await engine.dispose()


def execute(url: str, *statements: str) -> list[Any]:
    return asyncio.run(_execute(url, *statements))


def test_freezing_the_query_backfills_existing_runs_both_ways(empty_database_url: str) -> None:
    url = empty_database_url
    config = alembic_config(url)
    command.upgrade(config, NULLABLE_STATUS_REVISION)
    execute(
        url,
        "INSERT INTO topics (mesh_id, term) VALUES ('D006073', 'Gout')",
        "INSERT INTO sync_runs (kind, topic_id, status, since_date) "
        "VALUES ('first_load', 'D006073', 'succeeded', NULL), "
        "('daily', NULL, 'succeeded', '2026-12-08')",
    )

    upgrade(url)
    queries = execute(url, "SELECT kind, query FROM sync_runs ORDER BY kind")
    assert queries == [
        ("daily", {"mesh_id": None, "statuses": [], "since": "2026-12-08", "nct_ids": []}),
        ("first_load", {"mesh_id": "D006073", "statuses": [], "since": None, "nct_ids": []}),
    ]

    command.downgrade(config, NULLABLE_STATUS_REVISION)
    since = execute(url, "SELECT kind, since_date::text FROM sync_runs ORDER BY kind")
    assert since == [("daily", "2026-12-08"), ("first_load", None)]


KIND_CHECK = (
    "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck_sync_runs_kind'"
)


def test_backfill_runs_are_allowed_only_from_their_revision(empty_database_url: str) -> None:
    upgrade(empty_database_url)
    ((head,),) = execute(empty_database_url, KIND_CHECK)
    command.downgrade(alembic_config(empty_database_url), DISTINCT_TRIALS_REVISION)
    ((before,),) = execute(empty_database_url, KIND_CHECK)

    assert "backfill" in head
    assert "backfill" not in before and "catalog" in before
