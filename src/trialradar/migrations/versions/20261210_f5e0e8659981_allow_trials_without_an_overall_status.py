"""allow trials without an overall status

Revision ID: f5e0e8659981
Revises: 1f6c0764205e
Create Date: 2026-12-10 10:21:32.013027+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "f5e0e8659981"
down_revision: str | None = "1f6c0764205e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.alter_column("trials", "overall_status", existing_type=sa.VARCHAR(length=32), nullable=True)


def downgrade() -> None:
    # Fails while trials without a status exist: no silent data change.
    op.alter_column("trials", "overall_status", existing_type=sa.VARCHAR(length=32), nullable=False)
