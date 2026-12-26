"""Add indexed internal trace_id across Energy operational tables.

Revision ID: energy_0006
Revises: energy_0005
Create Date: 2026-12-26 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0006"
down_revision: str | Sequence[str] | None = "energy_0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES: tuple[tuple[str, str], ...] = (
    ("batch_manifests", "ix_batch_manifests_trace_id"),
    ("extraction_jobs", "ix_extraction_jobs_trace_id"),
    ("meter_events", "ix_meter_events_trace_id"),
    ("service_orders", "ix_service_orders_trace_id"),
    ("work_orders", "ix_work_orders_trace_id"),
    ("device_command_batches", "ix_device_command_batches_trace_id"),
    ("profile_read_batches", "ix_profile_read_batches_trace_id"),
)


def upgrade() -> None:
    for table_name, index_name in _TABLES:
        op.add_column(table_name, sa.Column("trace_id", sa.String(length=128), nullable=True))
        op.create_index(index_name, table_name, ["trace_id"])


def downgrade() -> None:
    for table_name, index_name in reversed(_TABLES):
        op.drop_index(index_name, table_name=table_name)
        op.drop_column(table_name, "trace_id")
