from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base

EXPLAIN_STATUSES = (
    "not_needed",
    "pending",
    "in_progress",
    "done",
    "guard_rejected",
    "skipped",
    "failed",
)


class TrialChange(Base):
    """What changed from version N to N+1 of a trial: one row per transition,
    significant or not, written by the change detection sweep.

    `changes` holds every change (domain.changes.Change.as_json);
    `change_types` only the types of the significant ones. A transition whose
    diff raised has `classify_error`, no changes and is not significant.
    `template_text` is set when significant; `explanation` only when the LLM
    wrote one that passed the guard. The feed shows the explanation if
    present, else the template.
    """

    __tablename__ = "trial_changes"
    __table_args__ = (
        UniqueConstraint("nct_id", "to_version"),
        CheckConstraint("to_version = from_version + 1", name="consecutive"),
        CheckConstraint(
            "explain_status IN ({})".format(", ".join(f"'{s}'" for s in EXPLAIN_STATUSES)),
            name="explain_status",
        ),
        Index("ix_trial_changes_change_types", "change_types", postgresql_using="gin"),
        Index("ix_trial_changes_feed", text("detected_at DESC"), text("id DESC")),
        Index(
            "ix_trial_changes_explain_open",
            "explain_status",
            postgresql_where=text("explain_status IN ('pending', 'in_progress')"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nct_id: Mapped[str] = mapped_column(ForeignKey("trials.nct_id"))
    from_version: Mapped[int] = mapped_column(Integer)
    to_version: Mapped[int] = mapped_column(Integer)
    detected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # The new version's lastUpdatePostDate, known only while it is the
    # trial's current version (normalize drops it from the stored document).
    source_updated_on: Mapped[date | None] = mapped_column(Date)
    # domain.changes.RULES_VERSION that classified this row.
    rules_version: Mapped[int] = mapped_column(Integer)
    significant: Mapped[bool] = mapped_column(Boolean)
    change_types: Mapped[list[str]] = mapped_column(ARRAY(Text))
    changes: Mapped[list[dict[str, Any]]] = mapped_column(JSONB)
    classify_error: Mapped[str | None] = mapped_column(Text)
    template_text: Mapped[str | None] = mapped_column(Text)
    explanation: Mapped[str | None] = mapped_column(Text)
    explanation_model: Mapped[str | None] = mapped_column(String(128))
    explain_status: Mapped[str] = mapped_column(String(16))
    explain_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    explained_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
