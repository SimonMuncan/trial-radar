from sqlalchemy import ForeignKey, Index
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class BundleTopic(Base):
    """A topic in a bundle."""

    __tablename__ = "bundle_topics"
    __table_args__ = (
        # Which bundles contain a topic (follower count of a topic).
        Index("ix_bundle_topics_mesh_id", "mesh_id"),
    )

    bundle_id: Mapped[int] = mapped_column(
        ForeignKey("bundles.id", ondelete="CASCADE"), primary_key=True
    )
    mesh_id: Mapped[str] = mapped_column(ForeignKey("topics.mesh_id"), primary_key=True)
