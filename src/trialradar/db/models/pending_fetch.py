from datetime import datetime
from typing import Literal

from sqlalchemy import CheckConstraint, DateTime, Integer, String, func, text
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class PendingFetch(Base):
    """Trials to fetch by NCT ID: a durable queue filled by the catalog run
    (untracked trials that map to a followed topic, tracked trials whose
    topics drifted) and drained by backfill runs, which move IDs into their
    frozen query. A failed or taken-over backfill puts all its IDs back.

    `reason` says why: 'missing' (untracked, maps to a followed topic) or
    'drift' (tracked, stored topics differ). A backfill skips 'missing' IDs
    that became tracked meanwhile (e.g. by a first load racing the catalog);
    'drift' IDs are always fetched, since their stored topics are stale.
    """

    __tablename__ = "pending_fetch"
    __table_args__ = (CheckConstraint("reason IN ('missing', 'drift')", name="reason"),)

    nct_id: Mapped[str] = mapped_column(String(11), primary_key=True)
    reason: Mapped[Literal["missing", "drift"]] = mapped_column(String(8))
    found_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # Failed backfills that held this ID; at sync_max_attempts it moves to
    # quarantined_trials instead of coming back here.
    attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
