"""freeze the query of a sync run

Revision ID: 9b5c32b69bae
Revises: f5e0e8659981
Create Date: 2026-12-10 10:21:54.016886+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "9b5c32b69bae"
down_revision: str | None = "f5e0e8659981"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Existing rows (none are expected yet) get a query rebuilt from what the
    # row knows: its topic and since date. The default is only for the backfill.
    op.add_column(
        "sync_runs",
        sa.Column(
            "query",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text(
                """'{"mesh_id": null, "statuses": [], "since": null, "nct_ids": []}'::jsonb"""
            ),
        ),
    )
    op.execute(
        "UPDATE sync_runs SET query = jsonb_build_object("
        "'mesh_id', topic_id, 'statuses', '[]'::jsonb, "
        "'since', to_char(since_date, 'YYYY-MM-DD'), 'nct_ids', '[]'::jsonb)"
    )
    op.alter_column("sync_runs", "query", server_default=None)
    op.drop_column("sync_runs", "since_date")


def downgrade() -> None:
    op.add_column(
        "sync_runs", sa.Column("since_date", sa.DATE(), autoincrement=False, nullable=True)
    )
    op.execute("UPDATE sync_runs SET since_date = (query->>'since')::date")
    op.drop_column("sync_runs", "query")
