"""The migration chain against a real, empty Postgres database."""

import asyncio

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

TOPICS = {
    "tables": {"users", "topics", "bundles", "bundle_topics", "user_topics", "user_bundles"},
    "views": {"followed_topics"},
    "extensions": {"pg_trgm"},
    "triggers": {"topics_set_updated_at", "bundles_set_updated_at"},
    "set_updated_at": {"set_updated_at"},
}

HEAD = {
    **TOPICS,
    "tables": TOPICS["tables"] | {"trials", "trial_topics", "trial_versions", "sync_runs"},
    "triggers": TOPICS["triggers"] | {"trials_set_updated_at"},
}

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

    command.downgrade(config, "-1")
    assert schema(empty_database_url) == TOPICS

    command.downgrade(config, USERS_REVISION)
    assert schema(empty_database_url) == USERS_ONLY
