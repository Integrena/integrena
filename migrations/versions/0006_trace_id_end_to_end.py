"""Add internal end-to-end trace_id to raw_event_audit, delivery_ledger, notification_records, and sync_runs.

Revision ID: platform_0006
Revises: platform_0005
Create Date: 2026-12-26 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0006"
down_revision: str | Sequence[str] | None = "platform_0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("raw_event_audit", sa.Column("trace_id", sa.String(length=128), nullable=True))
    op.create_index("ix_raw_event_audit_trace_id", "raw_event_audit", ["trace_id"])
    op.create_index(
        "ix_raw_event_audit_trace_received_id",
        "raw_event_audit",
        ["trace_id", sa.text("received_at_utc DESC"), sa.text("id DESC")],
        postgresql_where=sa.text("trace_id IS NOT NULL"),
    )

    op.add_column("delivery_ledger", sa.Column("trace_id", sa.String(length=128), nullable=True))
    op.create_index("ix_delivery_ledger_trace_id", "delivery_ledger", ["trace_id"])

    op.add_column(
        "notification_records",
        sa.Column("trace_id", sa.String(length=128), nullable=True),
    )
    op.create_index("ix_notification_records_trace_id", "notification_records", ["trace_id"])

    op.add_column("sync_runs", sa.Column("trace_id", sa.String(length=128), nullable=True))
    op.create_index("ix_sync_runs_trace_id", "sync_runs", ["trace_id"])


def downgrade() -> None:
    op.drop_index("ix_sync_runs_trace_id", table_name="sync_runs")
    op.drop_column("sync_runs", "trace_id")

    op.drop_index("ix_notification_records_trace_id", table_name="notification_records")
    op.drop_column("notification_records", "trace_id")

    op.drop_index("ix_delivery_ledger_trace_id", table_name="delivery_ledger")
    op.drop_column("delivery_ledger", "trace_id")

    op.drop_index("ix_raw_event_audit_trace_received_id", table_name="raw_event_audit")
    op.drop_index("ix_raw_event_audit_trace_id", table_name="raw_event_audit")
    op.drop_column("raw_event_audit", "trace_id")
