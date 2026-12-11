import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class QuarantinedTrial(Base):
    """A trial that could not be stored, or whose backfills kept failing.

    save_page stores each page in one statement per table; when that raises a
    data or integrity error, it stores the page trial by trial, each in its own
    savepoint, and records here the trials that fail, so the rest of the page
    is stored. Later pages and backfills skip a quarantined trial until it is
    released (make quarantine-release), which queues it for the next backfill.

    No foreign key to trials: a quarantined trial may never have been stored.
    """

    __tablename__ = "quarantined_trials"

    nct_id: Mapped[str] = mapped_column(String(11), primary_key=True)
    # The last error, truncated.
    error: Mapped[str] = mapped_column(Text)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # The run that last failed on it; kept when the run's row goes.
    sync_run_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("sync_runs.id", ondelete="SET NULL")
    )
