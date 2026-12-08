"""SQLAlchemy models. Tables are described in docs/architecture.md (Data Model)."""

from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass
