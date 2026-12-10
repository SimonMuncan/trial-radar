"""add catalog staging, pending fetches and backfill runs

Revision ID: 7f219e62fd0f
Revises: d23b0d905a35
Create Date: 2026-12-10 12:28:32.857203+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "7f219e62fd0f"
down_revision: str | None = "d23b0d905a35"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


KINDS_BEFORE = "kind IN ('first_load', 'daily', 'catalog')"
KINDS_AFTER = "kind IN ('first_load', 'daily', 'catalog', 'backfill')"


def upgrade() -> None:
    # Autogenerate does not compare check constraints: replaced by hand.
    op.drop_constraint(op.f("ck_sync_runs_kind"), "sync_runs", type_="check")
    op.create_check_constraint(op.f("ck_sync_runs_kind"), "sync_runs", KINDS_AFTER)
    op.create_table(
        "pending_fetch",
        sa.Column("nct_id", sa.String(length=11), nullable=False),
        sa.Column("reason", sa.String(length=8), nullable=False),
        sa.Column(
            "found_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.CheckConstraint("reason IN ('missing', 'drift')", name=op.f("ck_pending_fetch_reason")),
        sa.PrimaryKeyConstraint("nct_id", name=op.f("pk_pending_fetch")),
    )
    op.create_table(
        "catalog_topics",
        sa.Column("sync_run_id", sa.UUID(), nullable=False),
        sa.Column("mesh_id", sa.String(length=16), nullable=False),
        sa.Column("term", sa.Text(), nullable=False),
        sa.Column("study_count", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(
            ["sync_run_id"],
            ["sync_runs.id"],
            name=op.f("fk_catalog_topics_sync_run_id_sync_runs"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("sync_run_id", "mesh_id", name=op.f("pk_catalog_topics")),
    )


def downgrade() -> None:
    op.drop_table("catalog_topics")
    op.drop_table("pending_fetch")
    # Fails while backfill runs exist: no silent data change.
    op.drop_constraint(op.f("ck_sync_runs_kind"), "sync_runs", type_="check")
    op.create_check_constraint(op.f("ck_sync_runs_kind"), "sync_runs", KINDS_BEFORE)
