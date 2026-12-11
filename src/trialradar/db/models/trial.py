from datetime import date, datetime
from typing import Any

from sqlalchemy import Date, DateTime, Index, Integer, String, Text, func, text
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class Trial(Base):
    """A tracked trial, stored once whatever the number of topics it maps to.

    `content_hash` and `hash_version` describe the current version, so a page
    of trials is compared without reading their versions. Source metadata that
    is not part of the hash lives here too and is refreshed on every fetch.

    `overall_status`, `phases` and `countries` are copied from the current
    version: reading-time filters for overviews and watchlists, never ingest
    scope.
    """

    __tablename__ = "trials"
    __table_args__ = (
        Index("ix_trials_overall_status", "overall_status"),
        Index("ix_trials_phases", "phases", postgresql_using="gin"),
        Index("ix_trials_countries", "countries", postgresql_using="gin"),
    )

    nct_id: Mapped[str] = mapped_column(String(11), primary_key=True)
    current_version: Mapped[int] = mapped_column(Integer)
    content_hash: Mapped[str] = mapped_column(String(64))
    # domain.versioning.HASH_VERSION that produced content_hash.
    hash_version: Mapped[int] = mapped_column(Integer)
    # The latest derivedSection (MeSH terms computed by the registry); not hashed.
    derived: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    # lastUpdatePostDate: volatile, so not hashed; shown in the topic overview.
    last_update_posted: Mapped[date | None] = mapped_column(Date)
    # overallStatus, e.g. RECRUITING; None when the source has none.
    overall_status: Mapped[str | None] = mapped_column(String(32))
    # designModule phases, e.g. {PHASE2, PHASE3}; empty when not applicable.
    phases: Mapped[list[str]] = mapped_column(ARRAY(Text), server_default=text("'{}'"))
    # Distinct location countries.
    countries: Mapped[list[str]] = mapped_column(ARRAY(Text), server_default=text("'{}'"))
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # Kept current by the set_updated_at() trigger, for ORM and raw SQL alike.
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
