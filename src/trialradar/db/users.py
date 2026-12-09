"""User rows, keyed by the Cognito subject (sub)."""

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from trialradar.db.models import User


async def get_or_create_user(session: AsyncSession, cognito_sub: str) -> User:
    """Return the user for this sub, creating the row on first sight.

    The common case (the user exists) costs one SELECT. Two concurrent first
    requests can both miss it; INSERT ... ON CONFLICT DO NOTHING lets exactly one
    of them insert, and the other reads the winner's row.
    """
    by_sub = select(User).where(User.cognito_sub == cognito_sub)

    user = await session.scalar(by_sub)
    if user is not None:
        return user

    inserted: User | None = await session.scalar(
        insert(User)
        .values(cognito_sub=cognito_sub)
        .on_conflict_do_nothing(index_elements=[User.cognito_sub])
        .returning(User)
    )
    if inserted is not None:
        return inserted

    return (await session.scalars(by_sub)).one()
