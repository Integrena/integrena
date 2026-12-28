"""Add PostgreSQL CQRS workflow & schedule index tables for O(1) Cockpit catalog reads.

Revision ID: platform_0008
Revises: platform_0007
Create Date: 2026-12-28 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0008"
down_revision: str | Sequence[str] | None = "platform_0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "workflow_executions_index",
        sa.Column("workflow_id", sa.String(length=256), primary_key=True),
        sa.Column("run_id", sa.String(length=128), nullable=False),
        sa.Column("workflow_type", sa.String(length=160), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("task_queue", sa.String(length=128), nullable=False),
        sa.Column("start_time_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("close_time_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("execution_duration_ms", sa.BigInteger(), nullable=True),
        sa.Column("history_length", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column(
            "synced_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_wf_exec_idx_type_start",
        "workflow_executions_index",
        [
            "workflow_type",
            sa.text("start_time_utc DESC NULLS LAST"),
            sa.text("workflow_id DESC"),
        ],
    )
    op.create_index(
        "ix_wf_exec_idx_type_wfid_start",
        "workflow_executions_index",
        ["workflow_type", "workflow_id", sa.text("start_time_utc DESC NULLS LAST")],
        postgresql_ops={"workflow_id": "varchar_pattern_ops"},
    )
    op.create_index(
        "ix_wf_exec_idx_retention_synced",
        "workflow_executions_index",
        ["synced_at_utc"],
        postgresql_where=sa.text("status <> 'RUNNING'"),
    )

    op.create_table(
        "workflow_schedules_index",
        sa.Column("schedule_id", sa.String(length=256), primary_key=True),
        sa.Column("workflow_type", sa.String(length=160), nullable=False),
        sa.Column("paused", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.Column("cadence_label", sa.String(length=128), nullable=False, server_default=""),
        sa.Column("next_action_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("recent_action_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column(
            "synced_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_wf_sched_idx_type_paused",
        "workflow_schedules_index",
        ["workflow_type", "paused"],
    )

    op.create_table(
        "workflow_index_checkpoints",
        sa.Column("namespace", sa.String(length=128), primary_key=True),
        sa.Column("leader_id", sa.String(length=160), nullable=False),
        sa.Column("lease_expires_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_visibility_cursor_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )


def downgrade() -> None:
    op.drop_table("workflow_index_checkpoints")
    op.drop_index(
        "ix_wf_sched_idx_type_paused",
        table_name="workflow_schedules_index",
        if_exists=True,
    )
    op.drop_table("workflow_schedules_index")
    op.drop_index(
        "ix_wf_exec_idx_retention_synced",
        table_name="workflow_executions_index",
        if_exists=True,
    )
    op.drop_index(
        "ix_wf_exec_idx_type_wfid_start",
        table_name="workflow_executions_index",
        if_exists=True,
    )
    op.drop_index(
        "ix_wf_exec_idx_type_start",
        table_name="workflow_executions_index",
        if_exists=True,
    )
    op.drop_table("workflow_executions_index")
