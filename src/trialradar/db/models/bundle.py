import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Identity, Integer, String, Text, func, text
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class Bundle(Base):
    """An admin-curated, named group of topics. Following a bundle follows its
    topics while it is published and not archived (view followed_topics)."""

    __tablename__ = "bundles"

    id: Mapped[int] = mapped_column(Integer, Identity(), primary_key=True)
    slug: Mapped[str] = mapped_column(String(64), unique=True)
    name: Mapped[str] = mapped_column(String(200))
    description: Mapped[str | None] = mapped_column(Text)
    # Visible in the catalog and can be followed.
    published: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    # Archived bundles are unpublished; follows and data are kept.
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # The admin who created the bundle; None for seeded bundles.
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("users.id", ondelete="SET NULL")
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # Kept current by the set_updated_at() trigger, for ORM and raw SQL alike.
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
