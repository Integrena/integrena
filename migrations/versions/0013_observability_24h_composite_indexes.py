"""Add composite 24h observability indexes for platform health & pipeline metrics.

Revision ID: platform_0013
Revises: platform_0012
Create Date: 2027-01-01 20:30:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "platform_0013"
down_revision: str | Sequence[str] | None = "platform_0012"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_trace_events_event_type_created",
        "trace_events",
        ["event_type", "created_at_utc"],
    )
    op.create_index(
        "ix_raw_event_audit_status_received",
        "raw_event_audit",
        ["status", "received_at_utc"],
    )
    op.create_index(
        "ix_delivery_ledger_status_created",
        "delivery_ledger",
        ["status", "created_at_utc"],
    )
    op.create_index(
        "ix_wf_exec_idx_status_start",
        "workflow_executions_index",
        ["status", "start_time_utc"],
    )


def downgrade() -> None:
    op.drop_index("ix_wf_exec_idx_status_start", table_name="workflow_executions_index")
    op.drop_index("ix_delivery_ledger_status_created", table_name="delivery_ledger")
    op.drop_index("ix_raw_event_audit_status_received", table_name="raw_event_audit")
    op.drop_index("ix_trace_events_event_type_created", table_name="trace_events")
