"""What ingestion gave up on, for operators (make quarantine, make
quarantine-release).

- Trials in quarantined_trials: they could not be stored, or their backfills
  kept failing. Pages and backfills skip them.
- Topics whose first load failed sync_max_attempts times in a row: the daily
  plan no longer loads them.

Releasing a trial deletes its quarantine row and queues it in pending_fetch,
so the next backfill fetches it again; releasing a topic resets its load
failures, so the next plan loads it. If the cause is still there, it ends up
in quarantine again.
"""

import re
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.db.models import PendingFetch, QuarantinedTrial, Topic

NCT_ID = re.compile(r"NCT\d{8}")
MESH_ID = re.compile(r"D\d{6,9}")


@dataclass(frozen=True, slots=True)
class HeldTrial:
    nct_id: str
    first_seen_at: datetime
    last_seen_at: datetime
    error: str


@dataclass(frozen=True, slots=True)
class HeldTopic:
    mesh_id: str
    term: str
    load_failures: int


@dataclass(frozen=True, slots=True)
class Released:
    trials: int
    topics: int


class SqlQuarantine:
    def __init__(
        self, session_factory: async_sessionmaker[AsyncSession], *, max_attempts: int
    ) -> None:
        self._sessions = session_factory
        self._max_attempts = max_attempts

    async def held(self) -> tuple[list[HeldTrial], list[HeldTopic]]:
        async with self._sessions() as session:
            trials = await session.execute(
                select(
                    QuarantinedTrial.nct_id,
                    QuarantinedTrial.first_seen_at,
                    QuarantinedTrial.last_seen_at,
                    QuarantinedTrial.error,
                ).order_by(QuarantinedTrial.nct_id)
            )
            topics = await session.execute(
                select(Topic.mesh_id, Topic.term, Topic.load_failures)
                .where(Topic.load_failures >= self._max_attempts)
                .order_by(Topic.mesh_id)
            )
            return [HeldTrial(*row) for row in trials], [HeldTopic(*row) for row in topics]

    async def release(self, target: str | None = None) -> Released:
        """Everything (None), one trial (an NCT ID) or one topic (a MeSH ID)."""
        if target is not None and not (NCT_ID.fullmatch(target) or MESH_ID.fullmatch(target)):
            raise ValueError(f"not an NCT ID or a MeSH ID: {target!r}")
        async with self._sessions() as session, session.begin():
            trials = topics = 0
            if target is None or NCT_ID.fullmatch(target):
                stmt = delete(QuarantinedTrial)
                if target is not None:
                    stmt = stmt.where(QuarantinedTrial.nct_id == target)
                ids = list(await session.scalars(stmt.returning(QuarantinedTrial.nct_id)))
                if ids:
                    queued = pg_insert(PendingFetch).values(
                        [{"nct_id": nct_id, "reason": "drift"} for nct_id in ids]
                    )
                    await session.execute(
                        queued.on_conflict_do_update(
                            index_elements=[PendingFetch.nct_id],
                            set_={"reason": "drift", "attempts": 0},
                        )
                    )
                trials = len(ids)
            if target is None or MESH_ID.fullmatch(target):
                reset = update(Topic).where(Topic.load_failures > 0)
                if target is not None:
                    reset = reset.where(Topic.mesh_id == target)
                result = await session.execute(reset.values(load_failures=0))
                topics = result.rowcount  # type: ignore[attr-defined]
            return Released(trials=trials, topics=topics)
