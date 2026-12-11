"""The followed_topics view: which user follows which topic, directly or through
a published, non-archived bundle. A topic is followed while it has a row here.

Declared on its own MetaData, not Base.metadata: Alembic must not try to create
it as a table. The view itself is created in the migrations.
"""

from sqlalchemy import Column, MetaData, String, Table
from sqlalchemy.dialects.postgresql import UUID

followed_topics = Table(
    "followed_topics",
    MetaData(),
    Column("user_id", UUID(as_uuid=True), nullable=False),
    Column("mesh_id", String(16), nullable=False),
)
