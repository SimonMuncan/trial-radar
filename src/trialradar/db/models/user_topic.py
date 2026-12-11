import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, func
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class UserTopic(Base):
    """A user following a topic directly."""

    __tablename__ = "user_topics"
    __table_args__ = (Index("ix_user_topics_mesh_id", "mesh_id"),)

    user_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    mesh_id: Mapped[str] = mapped_column(ForeignKey("topics.mesh_id"), primary_key=True)
    followed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
