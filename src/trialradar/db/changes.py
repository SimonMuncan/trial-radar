"""ChangeRepository on PostgreSQL: the change detection sweep's reads and writes.

A sweep reads up to N versions > 1 that have no trial_changes row (an
anti-join on the unique key (nct_id, to_version): a merge anti join on two
index-only scans, measured at 241 ms for the worst case of 1 million
versions), together with the version before each, and stores one row per
transition in the same transaction.

Concurrent sweeps may read the same transitions. INSERT ... ON CONFLICT DO
NOTHING makes the second one wait for the first one's commit and then skip
those rows, and RETURNING tells each sweep which rows it inserted, so only
one of them sends the explain messages.
"""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from sqlalchemy import and_, case, exists, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from trialradar.clients.ports import (
    DetectedChange,
    StoredChange,
    VersionTransition,
)
from trialradar.db.models import Trial, TrialChange, TrialVersion


class SqlDetectionBatch:
    def __init__(self, session: AsyncSession, transitions: list[VersionTransition]) -> None:
        self._session = session
        self._transitions = transitions

    @property
    def transitions(self) -> Sequence[VersionTransition]:
        return self._transitions

    async def store(self, changes: Sequence[DetectedChange]) -> list[StoredChange]:
        if not changes:
            return []
        statement = (
            insert(TrialChange)
            .values(
                [
                    {
                        "nct_id": c.nct_id,
                        "from_version": c.to_version - 1,
                        "to_version": c.to_version,
                        "source_updated_on": c.source_updated_on,
                        "rules_version": c.rules_version,
                        "significant": c.significant,
                        "change_types": c.change_types,
                        "changes": c.changes,
                        "classify_error": c.classify_error,
                        "template_text": c.template_text,
                        "explain_status": "pending" if c.significant else "not_needed",
                    }
                    for c in changes
                ]
            )
            .on_conflict_do_nothing(index_elements=["nct_id", "to_version"])
            .returning(TrialChange.id, TrialChange.significant)
        )
        rows = (await self._session.execute(statement)).all()
        return [StoredChange(id=row.id, significant=row.significant) for row in rows]


class SqlChangeRepository:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = session_factory

    @asynccontextmanager
    async def detection_batch(self, limit: int) -> AsyncIterator[SqlDetectionBatch]:
        curr = aliased(TrialVersion)
        prev = aliased(TrialVersion)
        query = (
            select(
                curr.nct_id,
                curr.version,
                prev.data.label("prev_data"),
                curr.data.label("curr_data"),
                case(
                    (Trial.current_version == curr.version, Trial.last_update_posted),
                    else_=None,
                ).label("source_updated_on"),
            )
            .join(prev, and_(prev.nct_id == curr.nct_id, prev.version == curr.version - 1))
            .join(Trial, Trial.nct_id == curr.nct_id)
            .where(
                curr.version > 1,
                ~exists().where(
                    TrialChange.nct_id == curr.nct_id, TrialChange.to_version == curr.version
                ),
            )
            .order_by(curr.nct_id, curr.version)
            .limit(limit)
        )
        async with self._sessions() as session, session.begin():
            rows = (await session.execute(query)).all()
            yield SqlDetectionBatch(
                session,
                [
                    VersionTransition(
                        nct_id=row.nct_id,
                        to_version=row.version,
                        prev_data=row.prev_data,
                        curr_data=row.curr_data,
                        source_updated_on=row.source_updated_on,
                    )
                    for row in rows
                ],
            )
