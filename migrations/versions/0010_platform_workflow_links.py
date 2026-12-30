"""Add generic platform_workflow_links table for Connected Workflows run trees and callbacks.

Revision ID: platform_0010
Revises: platform_0009
Create Date: 2026-12-30 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0010"
down_revision: str | Sequence[str] | None = "platform_0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "platform_workflow_links",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("module_name", sa.String(length=64), nullable=False),
        sa.Column("root_workflow_id", sa.String(length=256), nullable=False),
        sa.Column("parent_workflow_id", sa.String(length=256), nullable=False),
        sa.Column("parent_workflow_type", sa.String(length=160), nullable=False),
        sa.Column("child_workflow_id", sa.String(length=256), nullable=True),
        sa.Column("child_workflow_type", sa.String(length=160), nullable=True),
        sa.Column("link_kind", sa.String(length=32), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("correlation_key", sa.String(length=256), nullable=False),
        sa.Column("secondary_key", sa.String(length=256), nullable=True),
        sa.Column("item_label", sa.String(length=160), nullable=True),
        sa.Column("waiting_on_label", sa.String(length=128), nullable=True),
        sa.Column("root_trace_id", sa.String(length=64), nullable=True),
        sa.Column("child_trace_id", sa.String(length=64), nullable=True),
        sa.Column("connection_id", sa.String(length=64), nullable=True),
        sa.Column("vendor", sa.String(length=64), nullable=True),
        sa.Column("expires_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("linked_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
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
        sa.CheckConstraint("btrim(module_name) <> ''", name="ck_pwl_module_non_blank"),
        sa.CheckConstraint("btrim(root_workflow_id) <> ''", name="ck_pwl_root_wf_non_blank"),
        sa.CheckConstraint("btrim(parent_workflow_id) <> ''", name="ck_pwl_parent_wf_non_blank"),
        sa.CheckConstraint(
            "btrim(parent_workflow_type) <> ''", name="ck_pwl_parent_type_non_blank"
        ),
        sa.CheckConstraint("btrim(correlation_key) <> ''", name="ck_pwl_corr_key_non_blank"),
        sa.CheckConstraint(
            "link_kind IN ('ASYNC_CALLBACK', 'CHILD_WORKFLOW', 'CONTINUATION', "
            "'EXPIRY_SWEEP', 'LATE_CALLBACK_SUPPRESSED')",
            name="ck_pwl_link_kind_valid",
        ),
        sa.CheckConstraint(
            "status IN ('WAITING', 'RUNNING', 'COMPLETED', 'FAILED', 'EXPIRED', 'LATE_SUPPRESSED')",
            name="ck_pwl_status_valid",
        ),
    )
    op.create_index(
        "uq_pwl_active_corr_key",
        "platform_workflow_links",
        ["module_name", "correlation_key"],
        unique=True,
        postgresql_where=sa.text("link_kind <> 'LATE_CALLBACK_SUPPRESSED'"),
    )
    op.create_index(
        "ix_pwl_corr_key",
        "platform_workflow_links",
        ["correlation_key"],
    )
    op.create_index(
        "ix_pwl_secondary_key",
        "platform_workflow_links",
        ["secondary_key", "module_name"],
        postgresql_where=sa.text("secondary_key IS NOT NULL"),
    )
    op.create_index(
        "ix_pwl_item_label",
        "platform_workflow_links",
        ["item_label"],
        postgresql_where=sa.text("item_label IS NOT NULL"),
    )
    op.create_index(
        "ix_pwl_parent_created",
        "platform_workflow_links",
        ["parent_workflow_id", sa.desc("created_at_utc"), sa.desc("id")],
    )
    op.create_index(
        "ix_pwl_parent_status_created",
        "platform_workflow_links",
        ["parent_workflow_id", "status", sa.desc("created_at_utc"), sa.desc("id")],
    )
    op.create_index(
        "ix_pwl_child_wf",
        "platform_workflow_links",
        ["child_workflow_id", sa.desc("created_at_utc"), sa.desc("id")],
        postgresql_where=sa.text("child_workflow_id IS NOT NULL"),
    )
    op.create_index(
        "ix_pwl_root_trace",
        "platform_workflow_links",
        ["root_trace_id"],
        postgresql_where=sa.text("root_trace_id IS NOT NULL"),
    )
    op.create_index(
        "ix_pwl_child_trace",
        "platform_workflow_links",
        ["child_trace_id"],
        postgresql_where=sa.text("child_trace_id IS NOT NULL"),
    )
    op.create_index(
        "ix_pwl_waiting_expiry",
        "platform_workflow_links",
        ["module_name", "expires_at_utc", "id"],
        postgresql_where=sa.text("status = 'WAITING' AND expires_at_utc IS NOT NULL"),
    )
    op.create_index(
        "ix_pwl_waiting_parent_type",
        "platform_workflow_links",
        ["parent_workflow_type"],
        postgresql_where=sa.text("status = 'WAITING'"),
    )
    op.create_index(
        "ix_pwl_terminal_created_at",
        "platform_workflow_links",
        ["created_at_utc"],
        postgresql_where=sa.text("status NOT IN ('WAITING', 'RUNNING')"),
    )


def downgrade() -> None:
    op.drop_index(
        "ix_pwl_terminal_created_at", table_name="platform_workflow_links", if_exists=True
    )
    op.drop_index(
        "ix_pwl_waiting_parent_type", table_name="platform_workflow_links", if_exists=True
    )
    op.drop_index("ix_pwl_waiting_expiry", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("ix_pwl_child_trace", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("ix_pwl_root_trace", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("ix_pwl_child_wf", table_name="platform_workflow_links", if_exists=True)
    op.drop_index(
        "ix_pwl_parent_status_created", table_name="platform_workflow_links", if_exists=True
    )
    op.drop_index("ix_pwl_parent_created", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("ix_pwl_item_label", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("ix_pwl_secondary_key", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("ix_pwl_corr_key", table_name="platform_workflow_links", if_exists=True)
    op.drop_index("uq_pwl_active_corr_key", table_name="platform_workflow_links", if_exists=True)
    op.drop_table("platform_workflow_links")
