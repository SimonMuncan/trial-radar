import asyncio
import uuid

import pytest
from alembic import command
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.db.migrate import alembic_config
from trialradar.db.models import User
from trialradar.db.users import get_or_create_user

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]


def new_sub() -> str:
    return str(uuid.uuid4())


async def count_users(factory: Factory, sub: str) -> int:
    async with factory() as session:
        count = await session.scalar(
            select(func.count()).select_from(User).where(User.cognito_sub == sub)
        )
    return count or 0


async def test_first_call_creates_user_with_generated_fields(session_factory: Factory) -> None:
    sub = new_sub()

    async with session_factory() as session:
        user = await get_or_create_user(session, sub)
        await session.commit()

    assert user.cognito_sub == sub
    assert isinstance(user.id, uuid.UUID)
    assert user.created_at is not None


async def test_second_call_returns_the_same_row(session_factory: Factory) -> None:
    sub = new_sub()

    async with session_factory() as session:
        first = await get_or_create_user(session, sub)
        await session.commit()
    async with session_factory() as session:
        second = await get_or_create_user(session, sub)

    assert second.id == first.id
    assert await count_users(session_factory, sub) == 1


async def test_concurrent_first_requests_create_one_row(session_factory: Factory) -> None:
    """Request B misses the uncommitted row of request A, so its INSERT waits on
    A's lock; after A commits, B hits the conflict and reads A's row."""
    sub = new_sub()

    async with session_factory() as session_a, session_factory() as session_b:
        user_a = await get_or_create_user(session_a, sub)  # inserted, not committed
        request_b = asyncio.create_task(get_or_create_user(session_b, sub))
        await asyncio.sleep(0.3)
        assert not request_b.done(), "B should be blocked on A's uncommitted insert"

        await session_a.commit()
        user_b = await asyncio.wait_for(request_b, timeout=5)

    assert user_b.id == user_a.id
    assert await count_users(session_factory, sub) == 1


def test_models_and_migrations_are_in_sync(database_url: str) -> None:
    """Fails when a model changed without a migration (make migration MSG=...)."""
    command.check(alembic_config(database_url))
