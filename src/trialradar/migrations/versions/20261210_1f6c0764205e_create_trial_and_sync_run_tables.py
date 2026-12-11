"""create trial and sync run tables

Revision ID: 1f6c0764205e
Revises: 03ba460dbaf7
Create Date: 2026-12-10 09:44:30+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "1f6c0764205e"
down_revision: str | None = "03ba460dbaf7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "trials",
        sa.Column("nct_id", sa.String(length=11), nullable=False),
        sa.Column("current_version", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("hash_version", sa.Integer(), nullable=False),
        sa.Column("derived", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("last_update_posted", sa.Date(), nullable=True),
        sa.Column("overall_status", sa.String(length=32), nullable=False),
        sa.Column(
            "phases", postgresql.ARRAY(sa.Text()), server_default=sa.text("'{}'"), nullable=False
        ),
        sa.Column(
            "countries", postgresql.ARRAY(sa.Text()), server_default=sa.text("'{}'"), nullable=False
        ),
        sa.Column(
            "first_seen_at",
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
        sa.PrimaryKeyConstraint("nct_id", name=op.f("pk_trials")),
    )
    op.create_index(
        "ix_trials_countries", "trials", ["countries"], unique=False, postgresql_using="gin"
    )
    op.create_index("ix_trials_overall_status", "trials", ["overall_status"], unique=False)
    op.create_index("ix_trials_phases", "trials", ["phases"], unique=False, postgresql_using="gin")
    op.create_table(
        "sync_runs",
        sa.Column("id", sa.UUID(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("topic_id", sa.String(length=16), nullable=True),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column(
            "status", sa.String(length=16), server_default=sa.text("'running'"), nullable=False
        ),
        sa.Column("since_date", sa.Date(), nullable=True),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "heartbeat_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("next_page_seq", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("page_token", sa.Text(), nullable=True),
        sa.Column("total_count", sa.Integer(), nullable=True),
        sa.Column("fetched", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("new_versions", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "(kind = 'first_load') = (topic_id IS NOT NULL)",
            name=op.f("ck_sync_runs_topic_only_for_first_load"),
        ),
        sa.CheckConstraint(
            "kind IN ('first_load', 'daily', 'catalog')", name=op.f("ck_sync_runs_kind")
        ),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')", name=op.f("ck_sync_runs_status")
        ),
        sa.ForeignKeyConstraint(
            ["topic_id"], ["topics.mesh_id"], name=op.f("fk_sync_runs_topic_id_topics")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_sync_runs")),
    )
    op.create_index(
        "uq_sync_runs_kind_running_global",
        "sync_runs",
        ["kind"],
        unique=True,
        postgresql_where=sa.text("status = 'running' AND topic_id IS NULL"),
    )
    op.create_index(
        "uq_sync_runs_topic_id_running",
        "sync_runs",
        ["topic_id"],
        unique=True,
        postgresql_where=sa.text("status = 'running' AND topic_id IS NOT NULL"),
    )
    op.create_table(
        "trial_topics",
        sa.Column("nct_id", sa.String(length=11), nullable=False),
        sa.Column("mesh_id", sa.String(length=16), nullable=False),
        sa.ForeignKeyConstraint(
            ["nct_id"],
            ["trials.nct_id"],
            name=op.f("fk_trial_topics_nct_id_trials"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("nct_id", "mesh_id", name=op.f("pk_trial_topics")),
    )
    op.create_index(
        "ix_trial_topics_mesh_id_nct_id", "trial_topics", ["mesh_id", "nct_id"], unique=False
    )
    op.create_table(
        "trial_versions",
        sa.Column("nct_id", sa.String(length=11), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("data", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "fetched_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("sync_run_id", sa.UUID(), nullable=True),
        sa.ForeignKeyConstraint(
            ["nct_id"], ["trials.nct_id"], name=op.f("fk_trial_versions_nct_id_trials")
        ),
        sa.ForeignKeyConstraint(
            ["sync_run_id"],
            ["sync_runs.id"],
            name=op.f("fk_trial_versions_sync_run_id_sync_runs"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("nct_id", "version", name=op.f("pk_trial_versions")),
    )
    op.create_index(
        op.f("ix_trial_versions_sync_run_id"), "trial_versions", ["sync_run_id"], unique=False
    )
    # set_updated_at() comes from the previous revision.
    op.execute(
        "CREATE TRIGGER trials_set_updated_at BEFORE UPDATE ON trials "
        "FOR EACH ROW EXECUTE FUNCTION set_updated_at()"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER trials_set_updated_at ON trials")
    op.drop_index(op.f("ix_trial_versions_sync_run_id"), table_name="trial_versions")
    op.drop_table("trial_versions")
    op.drop_index("ix_trial_topics_mesh_id_nct_id", table_name="trial_topics")
    op.drop_table("trial_topics")
    op.drop_index(
        "uq_sync_runs_topic_id_running",
        table_name="sync_runs",
        postgresql_where=sa.text("status = 'running' AND topic_id IS NOT NULL"),
    )
    op.drop_index(
        "uq_sync_runs_kind_running_global",
        table_name="sync_runs",
        postgresql_where=sa.text("status = 'running' AND topic_id IS NULL"),
    )
    op.drop_table("sync_runs")
    op.drop_index("ix_trials_phases", table_name="trials", postgresql_using="gin")
    op.drop_index("ix_trials_overall_status", table_name="trials")
    op.drop_index("ix_trials_countries", table_name="trials", postgresql_using="gin")
    op.drop_table("trials")
