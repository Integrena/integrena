"""Add generic platform_workflow_correlations table for async callback signal correlation.

Revision ID: platform_0002
Revises: platform_0001
Create Date: 2026-12-23 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "platform_0002"
down_revision: str | Sequence[str] | None = "platform_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "platform_workflow_correlations",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("module_name", sa.String(length=64), nullable=False),
        sa.Column("correlation_key", sa.String(length=256), nullable=False),
        sa.Column("secondary_key", sa.String(length=256), nullable=True),
        sa.Column("group_key", sa.String(length=256), nullable=True),
        sa.Column("connection_id", sa.String(length=64), nullable=True),
        sa.Column("vendor", sa.String(length=64), nullable=True),
        sa.Column("workflow_id", sa.String(length=256), nullable=False),
        sa.Column("workflow_type", sa.String(length=160), nullable=False),
        sa.Column("signal_name", sa.String(length=128), nullable=False),
        sa.Column("is_terminal", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("expires_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("late_signal_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_late_signal_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "last_late_payload_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint("btrim(module_name) <> ''", name="ck_pwc_module_non_blank"),
        sa.CheckConstraint("btrim(correlation_key) <> ''", name="ck_pwc_corr_key_non_blank"),
        sa.CheckConstraint("btrim(workflow_id) <> ''", name="ck_pwc_workflow_id_non_blank"),
        sa.CheckConstraint("btrim(workflow_type) <> ''", name="ck_pwc_workflow_type_non_blank"),
        sa.CheckConstraint("btrim(signal_name) <> ''", name="ck_pwc_signal_name_non_blank"),
        sa.CheckConstraint("late_signal_count >= 0", name="ck_pwc_late_signal_count_non_neg"),
        sa.UniqueConstraint("module_name", "correlation_key", name="uq_pwc_module_corr_key"),
    )
    op.create_index("ix_pwc_secondary_key", "platform_workflow_correlations", ["secondary_key"])
    op.create_index(
        "ix_pwc_group_key_active",
        "platform_workflow_correlations",
        ["group_key", "is_terminal"],
    )
    op.create_index("ix_pwc_workflow_id", "platform_workflow_correlations", ["workflow_id"])
    op.create_index("ix_pwc_expires_at", "platform_workflow_correlations", ["expires_at_utc"])


def downgrade() -> None:
    op.drop_index("ix_pwc_expires_at", table_name="platform_workflow_correlations")
    op.drop_index("ix_pwc_workflow_id", table_name="platform_workflow_correlations")
    op.drop_index("ix_pwc_group_key_active", table_name="platform_workflow_correlations")
    op.drop_index("ix_pwc_secondary_key", table_name="platform_workflow_correlations")
    op.drop_table("platform_workflow_correlations")
