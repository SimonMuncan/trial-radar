"""Fixtures for integration tests against the local stack (make up, make infra).

Each test session gets a throwaway database, migrated with Alembic, so tests
never touch the development database and always run against the real schema.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager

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
