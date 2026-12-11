import uuid

from sqlalchemy import ForeignKey, String
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class SyncRunTrial(Base):
    """A trial a running sync run has fetched (stored or skipped by the keep
    rule): the exact count of distinct trials it saw, unaffected by restarts,
    repeated pages or trials that move between pages. Compared with the API's
    total_count when the run finishes; the run's rows are deleted then (and
    when it fails), so the table only holds running runs.

    No foreign key to trials: skipped trials are not stored.
    """

    __tablename__ = "sync_run_trials"

    sync_run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("sync_runs.id", ondelete="CASCADE"), primary_key=True
    )
    nct_id: Mapped[str] = mapped_column(String(11), primary_key=True)
