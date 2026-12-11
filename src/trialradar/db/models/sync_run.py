import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class SyncRun(Base):
    """One sync. Its id is the correlation id on every log line.

    A first load syncs one topic (`topic_id`); the daily, catalog and backfill
    runs are global and have no topic. A backfill fetches the NCT IDs frozen in
    its query, in batches.

    A run advances one API page per message: `next_page_seq` and `page_token`
    are its checkpoint, `heartbeat_at` tells reconciliation it is still moving.
    """

    __tablename__ = "sync_runs"
    __table_args__ = (
        CheckConstraint("kind IN ('first_load', 'daily', 'catalog', 'backfill')", name="kind"),
        CheckConstraint("status IN ('running', 'succeeded', 'failed')", name="status"),
        CheckConstraint(
            "(kind = 'first_load') = (topic_id IS NOT NULL)", name="topic_only_for_first_load"
        ),
        # At most one running first load per topic, enforced by the database.
        Index(
            "uq_sync_runs_topic_id_running",
            "topic_id",
            unique=True,
            postgresql_where=text("status = 'running' AND topic_id IS NOT NULL"),
        ),
        # At most one running global run (daily, catalog) per kind.
        Index(
            "uq_sync_runs_kind_running_global",
            "kind",
            unique=True,
            postgresql_where=text("status = 'running' AND topic_id IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    topic_id: Mapped[str | None] = mapped_column(ForeignKey("topics.mesh_id"))
    kind: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(16), server_default=text("'running'"))
    # The run's TrialQuery (TrialQuery.to_json), frozen at start: every page is
    # fetched with exactly this query, whatever changes meanwhile (e.g. the
    # daily watermark). Empty for the catalog run, which has no query.
    query: Mapped[dict[str, Any]] = mapped_column(JSONB)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    heartbeat_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    next_page_seq: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    # Token for page next_page_seq; None for page 0.
    page_token: Mapped[str | None] = mapped_column(Text)
    # The API's countTotal, read from page 0.
    total_count: Mapped[int | None] = mapped_column(Integer)
    fetched: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    new_versions: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    error: Mapped[str | None] = mapped_column(Text)
    # Times the daily plan resumed it as stale (no saved page for
    # sync_stale_after_seconds); a stale run already resumed sync_max_attempts
    # times is failed instead. Covers timeouts, crashes and lost messages.
    resumes: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    # A daily run that found a gap too long for its page budget: it fetched
    # nothing and asked for reloads of every followed topic instead.
    fallback: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    # A backfill's IDs that earlier failed backfills held: {nct_id: attempts},
    # only those above 0. A failed backfill puts its IDs back with attempts + 1.
    backfill_attempts: Mapped[dict[str, int] | None] = mapped_column(JSONB)
