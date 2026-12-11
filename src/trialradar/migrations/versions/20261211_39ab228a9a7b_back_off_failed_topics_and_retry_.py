"""back off failed topics and retry exhausted trials

Revision ID: 39ab228a9a7b
Revises: 0f8dc2ab2dc1
Create Date: 2026-12-11 09:21:15.741707+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "39ab228a9a7b"
down_revision: str | None = "0f8dc2ab2dc1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Existing rows: a trial quarantined by failed backfills says so in its error.
    op.add_column(
        "quarantined_trials",
        sa.Column("reason", sa.String(length=16), server_default="data_error", nullable=False),
    )
    op.execute(
        "UPDATE quarantined_trials SET reason = 'retry_exhausted' "
        "WHERE error LIKE 'in % failed backfills%'"
    )
    op.alter_column("quarantined_trials", "reason", server_default=None)
    op.create_check_constraint(
        op.f("ck_quarantined_trials_reason"),
        "quarantined_trials",
        "reason IN ('data_error', 'retry_exhausted')",
    )
    op.add_column(
        "topics", sa.Column("last_load_failed_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("topics", "last_load_failed_at")
    op.drop_constraint(op.f("ck_quarantined_trials_reason"), "quarantined_trials", type_="check")
    op.drop_column("quarantined_trials", "reason")
