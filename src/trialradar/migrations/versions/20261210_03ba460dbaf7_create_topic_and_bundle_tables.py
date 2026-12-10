"""create topic and bundle tables

Revision ID: 03ba460dbaf7
Revises: 011bd1730a07
Create Date: 2026-12-10 09:44:30+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "03ba460dbaf7"
down_revision: str | None = "011bd1730a07"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Written out here, not imported from the models: a migration must keep doing
# what it did when it was written.
TABLES_WITH_UPDATED_AT = ("topics", "bundles")

SET_UPDATED_AT = """
CREATE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$
"""

# Who follows which topic: directly, or through a published, non-archived bundle.
FOLLOWED_TOPICS = """
CREATE VIEW followed_topics AS
SELECT user_id, mesh_id FROM user_topics
UNION
SELECT ub.user_id, bt.mesh_id
FROM user_bundles ub
JOIN bundles b ON b.id = ub.bundle_id
JOIN bundle_topics bt ON bt.bundle_id = b.id
WHERE b.published AND b.archived_at IS NULL
"""


def upgrade() -> None:
    # Trigram index on topics.term (local topic search). Trusted extension: the
    # database owner may create it.
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    op.create_table(
        "topics",
        sa.Column("mesh_id", sa.String(length=16), nullable=False),
        sa.Column("term", sa.Text(), nullable=False),
        sa.Column("study_count", sa.Integer(), nullable=True),
        sa.Column("loaded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("refreshed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("mesh_id", name=op.f("pk_topics")),
    )
    op.create_index(
        "ix_topics_term_trgm",
        "topics",
        ["term"],
        unique=False,
        postgresql_using="gin",
        postgresql_ops={"term": "gin_trgm_ops"},
    )
    op.create_table(
        "bundles",
        sa.Column("id", sa.Integer(), sa.Identity(always=False), nullable=False),
        sa.Column("slug", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("published", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("archived_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", sa.UUID(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["created_by"],
            ["users.id"],
            name=op.f("fk_bundles_created_by_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_bundles")),
        sa.UniqueConstraint("slug", name=op.f("uq_bundles_slug")),
    )
    op.create_table(
        "user_topics",
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("mesh_id", sa.String(length=16), nullable=False),
        sa.Column(
            "followed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["mesh_id"], ["topics.mesh_id"], name=op.f("fk_user_topics_mesh_id_topics")
        ),
        sa.ForeignKeyConstraint(
            ["user_id"], ["users.id"], name=op.f("fk_user_topics_user_id_users"), ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("user_id", "mesh_id", name=op.f("pk_user_topics")),
    )
    op.create_index("ix_user_topics_mesh_id", "user_topics", ["mesh_id"], unique=False)
    op.create_table(
        "bundle_topics",
        sa.Column("bundle_id", sa.Integer(), nullable=False),
        sa.Column("mesh_id", sa.String(length=16), nullable=False),
        sa.ForeignKeyConstraint(
            ["bundle_id"],
            ["bundles.id"],
            name=op.f("fk_bundle_topics_bundle_id_bundles"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["mesh_id"], ["topics.mesh_id"], name=op.f("fk_bundle_topics_mesh_id_topics")
        ),
        sa.PrimaryKeyConstraint("bundle_id", "mesh_id", name=op.f("pk_bundle_topics")),
    )
    op.create_index("ix_bundle_topics_mesh_id", "bundle_topics", ["mesh_id"], unique=False)
    op.create_table(
        "user_bundles",
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("bundle_id", sa.Integer(), nullable=False),
        sa.Column(
            "followed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["bundle_id"], ["bundles.id"], name=op.f("fk_user_bundles_bundle_id_bundles")
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name=op.f("fk_user_bundles_user_id_users"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("user_id", "bundle_id", name=op.f("pk_user_bundles")),
    )
    op.create_index("ix_user_bundles_bundle_id", "user_bundles", ["bundle_id"], unique=False)

    op.execute(FOLLOWED_TOPICS)
    op.execute(SET_UPDATED_AT)
    for table in TABLES_WITH_UPDATED_AT:
        op.execute(
            f"CREATE TRIGGER {table}_set_updated_at BEFORE UPDATE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION set_updated_at()"
        )


def downgrade() -> None:
    for table in TABLES_WITH_UPDATED_AT:
        op.execute(f"DROP TRIGGER {table}_set_updated_at ON {table}")
    op.execute("DROP FUNCTION set_updated_at()")
    op.execute("DROP VIEW followed_topics")
    op.drop_index("ix_user_bundles_bundle_id", table_name="user_bundles")
    op.drop_table("user_bundles")
    op.drop_index("ix_bundle_topics_mesh_id", table_name="bundle_topics")
    op.drop_table("bundle_topics")
    op.drop_index("ix_user_topics_mesh_id", table_name="user_topics")
    op.drop_table("user_topics")
    op.drop_table("bundles")
    op.drop_index(
        "ix_topics_term_trgm",
        table_name="topics",
        postgresql_using="gin",
        postgresql_ops={"term": "gin_trgm_ops"},
    )
    op.drop_table("topics")
    op.execute("DROP EXTENSION IF EXISTS pg_trgm")
