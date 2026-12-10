from sqlalchemy import ForeignKey, Index, String
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class TrialTopic(Base):
    """A topic a trial maps to: its condition MeSH terms and their ancestors,
    from the trial's latest derivedSection. Rebuilt whenever the trial is
    fetched, and by the weekly catalog run.

    No foreign key to topics: a new MeSH id can show up on a trial before the
    next catalog run adds it to topics.
    """

    __tablename__ = "trial_topics"
    __table_args__ = (
        # Topic overview: keyset pagination on nct_id within one topic.
        Index("ix_trial_topics_mesh_id_nct_id", "mesh_id", "nct_id"),
    )

    nct_id: Mapped[str] = mapped_column(
        ForeignKey("trials.nct_id", ondelete="CASCADE"), primary_key=True
    )
    mesh_id: Mapped[str] = mapped_column(String(16), primary_key=True)
