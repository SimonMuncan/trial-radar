"""record changes between trial versions

Revision ID: 8a5cd3c591b6
Revises: 39ab228a9a7b
Create Date: 2026-12-11 12:11:40.748503+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "8a5cd3c591b6"
down_revision: str | None = "39ab228a9a7b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "trial_changes",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("nct_id", sa.String(length=11), nullable=False),
        sa.Column("from_version", sa.Integer(), nullable=False),
        sa.Column("to_version", sa.Integer(), nullable=False),
        sa.Column(
            "detected_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("source_updated_on", sa.Date(), nullable=True),
        sa.Column("rules_version", sa.Integer(), nullable=False),
        sa.Column("significant", sa.Boolean(), nullable=False),
        sa.Column("change_types", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("changes", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("classify_error", sa.Text(), nullable=True),
        sa.Column("template_text", sa.Text(), nullable=True),
        sa.Column("explanation", sa.Text(), nullable=True),
        sa.Column("explanation_model", sa.String(length=128), nullable=True),
        sa.Column("explain_status", sa.String(length=16), nullable=False),
        sa.Column("explain_attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("explained_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "explain_status IN ('not_needed', 'pending', 'in_progress', 'done',"
            " 'guard_rejected', 'skipped', 'failed')",
            name=op.f("ck_trial_changes_explain_status"),
        ),
        sa.CheckConstraint(
            "to_version = from_version + 1", name=op.f("ck_trial_changes_consecutive")
        ),
        sa.ForeignKeyConstraint(
            ["nct_id"], ["trials.nct_id"], name=op.f("fk_trial_changes_nct_id_trials")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_trial_changes")),
        sa.UniqueConstraint("nct_id", "to_version", name=op.f("uq_trial_changes_nct_id")),
    )
    op.create_index(
        "ix_trial_changes_change_types",
        "trial_changes",
        ["change_types"],
        unique=False,
        postgresql_using="gin",
    )
    op.create_index(
        "ix_trial_changes_explain_open",
        "trial_changes",
        ["explain_status"],
        unique=False,
        postgresql_where=sa.text("explain_status IN ('pending', 'in_progress')"),
    )
    op.create_index(
        "ix_trial_changes_feed",
        "trial_changes",
        [sa.literal_column("detected_at DESC"), sa.literal_column("id DESC")],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_trial_changes_feed", table_name="trial_changes")
    op.drop_index(
        "ix_trial_changes_explain_open",
        table_name="trial_changes",
        postgresql_where=sa.text("explain_status IN ('pending', 'in_progress')"),
    )
    op.drop_index(
        "ix_trial_changes_change_types", table_name="trial_changes", postgresql_using="gin"
    )
    op.drop_table("trial_changes")
