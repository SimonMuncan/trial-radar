import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, func
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class UserBundle(Base):
    """A user following a bundle, and through it the bundle's current topics."""

    __tablename__ = "user_bundles"
    __table_args__ = (Index("ix_user_bundles_bundle_id", "bundle_id"),)

    user_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    bundle_id: Mapped[int] = mapped_column(ForeignKey("bundles.id"), primary_key=True)
    followed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
