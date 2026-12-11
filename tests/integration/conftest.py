"""Fixtures for integration tests against the local stack (make up, make infra).

Each test session gets a throwaway database, migrated with Alembic, so
repository, service and in-process API tests never touch the development
database and always run against the real schema; they may truncate freely.

Tests through the deployed Lambdas (gateway, api) can only use the development
database, which the Lambdas are configured with. They delete exactly the rows
they create (deployed_email) and never truncate. The session check
dev_data_untouched fails the run if any development table's row count changed,
so make test-integration provably leaves the development data intact. It is
skipped when live tests run: those load real data on purpose (make test-live).
"""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager

import boto3
import pytest
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from trialradar.config import get_settings
from trialradar.db.migrate import upgrade


async def _execute_autocommit(url: str, statement: str) -> None:
    engine = create_async_engine(url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    async with engine.connect() as connection:
        await connection.execute(text(statement))
    await engine.dispose()


@contextmanager
def throwaway_database() -> Iterator[str]:
    """An empty database on the local server, dropped afterwards; yields its URL."""
    server_url = get_settings().database_url
    name = f"trialradar_test_{uuid.uuid4().hex[:8]}"
    asyncio.run(_execute_autocommit(server_url, f'CREATE DATABASE "{name}"'))
    try:
        yield make_url(server_url).set(database=name).render_as_string(hide_password=False)
    finally:
        asyncio.run(_execute_autocommit(server_url, f'DROP DATABASE "{name}" WITH (FORCE)'))


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    """Shared by the session: migrated to head, without the area seed (tests seed
    what they need)."""
    with throwaway_database() as url:
        upgrade(url)
        yield url


@pytest.fixture
def empty_database_url() -> Iterator[str]:
    """A fresh, unmigrated database per test, for migration tests."""
    with throwaway_database() as url:
        yield url


@pytest.fixture
async def session_factory(database_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(database_url, poolclass=NullPool)
    yield async_sessionmaker(bind=engine, expire_on_commit=False)
    await engine.dispose()


# The development database (deployed Lambdas)


async def _dev_row_counts() -> dict[str, int]:
    engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
    async with engine.connect() as connection:
        tables = (
            await connection.scalars(
                text("SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")
            )
        ).all()
        counts = {
            table: (await connection.scalar(text(f'SELECT count(*) FROM "{table}"'))) or 0
            for table in tables
        }
    await engine.dispose()
    return counts


@pytest.fixture(scope="session", autouse=True)
def dev_data_untouched(request: pytest.FixtureRequest) -> Iterator[None]:
    """Fails the session when a development table's row count changed. Needs
    nothing else writing meanwhile (the local schedule is disabled; do not run
    make plan during the tests)."""
    if any(item.get_closest_marker("live") for item in request.session.items):
        yield
        return
    before = asyncio.run(_dev_row_counts())
    yield
    after = asyncio.run(_dev_row_counts())
    changed = {
        table: (before.get(table), after.get(table))
        for table in sorted(set(before) | set(after))
        if before.get(table) != after.get(table)
    }
    assert not changed, f"integration tests changed the development data: {changed}"


async def _delete_dev_user(sub: str) -> None:
    engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
    async with engine.begin() as connection:
        # user_topics and user_bundles cascade; bundles keep created_by NULL.
        await connection.execute(text("DELETE FROM users WHERE cognito_sub = :sub"), {"sub": sub})
    await engine.dispose()


@pytest.fixture
def deployed_email(request: pytest.FixtureRequest) -> Iterator[str]:
    """A fresh address for a user created through the deployed Lambdas; the
    Cognito user and its users row (created by /auth/me) are deleted after."""
    address = f"{request.node.module.__name__.rsplit('.', 1)[-1]}-{uuid.uuid4().hex[:8]}"
    address = f"{address.replace('_', '-')}@example.com"
    yield address
    cognito = boto3.client("cognito-idp")
    pool = get_settings().cognito_user_pool_id
    with contextlib.suppress(cognito.exceptions.UserNotFoundException):
        user = cognito.admin_get_user(UserPoolId=pool, Username=address)
        sub = next(a["Value"] for a in user["UserAttributes"] if a["Name"] == "sub")
        asyncio.run(_delete_dev_user(sub))
        cognito.admin_delete_user(UserPoolId=pool, Username=address)
