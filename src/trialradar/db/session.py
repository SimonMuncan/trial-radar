"""Async database engine and sessions.

Lambda note: every invocation of a worker handler runs in its own event loop
(`asyncio.run`), and asyncpg connections are bound to the loop that opened them.
A pooled connection reused on the next (warm) invocation would belong to a closed
loop and fail. On Lambda the engine therefore uses NullPool: one connection per
unit of work, made cheap in production by RDS Proxy. Locally the pool is normal.
"""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from functools import lru_cache

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from trialradar.config import get_settings


def running_on_lambda() -> bool:
    return "AWS_LAMBDA_FUNCTION_NAME" in os.environ


@lru_cache
def get_engine() -> AsyncEngine:
    """hide_parameters: a database error carries its SQL but not its values,
    which can be thousands of NCT IDs (or anything a user typed)."""
    url = get_settings().database_url
    if running_on_lambda():
        return create_async_engine(url, poolclass=NullPool, hide_parameters=True)
    return create_async_engine(
        url, pool_size=5, max_overflow=5, pool_pre_ping=True, hide_parameters=True
    )


@lru_cache
def _session_factory() -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=get_engine(), expire_on_commit=False)


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Sessions for adapters that manage their own transactions (db.sync)."""
    return _session_factory()


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    """Transactional scope: commit on success, roll back on error."""
    async with _session_factory()() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
