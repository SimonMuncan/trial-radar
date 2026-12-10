from datetime import datetime

from sqlalchemy import DateTime, Index, Integer, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class Topic(Base):
    """A condition MeSH descriptor from ClinicalTrials.gov: the unit users follow.

    The weekly catalog run fills `term` and `study_count`; a topic seeded by a
    bundle preset exists before that with its preset term and no count. Whether
    a topic is followed is derived (view followed_topics), never stored.
    """

    __tablename__ = "topics"
    __table_args__ = (
        # Local search by term (ILIKE / similarity), needs the pg_trgm extension.
        Index(
            "ix_topics_term_trgm",
            "term",
            postgresql_using="gin",
            postgresql_ops={"term": "gin_trgm_ops"},
        ),
    )

    mesh_id: Mapped[str] = mapped_column(String(16), primary_key=True)
    term: Mapped[str] = mapped_column(Text)
    # Studies in all statuses tagged with this term or a narrower one; None until
    # the first catalog run. Above topic_max_studies a topic cannot be followed.
    study_count: Mapped[int | None] = mapped_column(Integer)
    # Last successful first load; None means the next plan loads it if followed.
    loaded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Last catalog run that reported the topic.
    refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # Kept current by the set_updated_at() trigger, for ORM and raw SQL alike.
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
