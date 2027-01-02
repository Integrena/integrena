"""Add execution_engine discriminator column to sync_runs for STREAM_DIRECT vs TEMPORAL runs.

Revision ID: platform_0009
Revises: platform_0008
Create Date: 2026-12-28 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0009"
down_revision: str | Sequence[str] | None = "platform_0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "sync_runs",
        sa.Column(
            "execution_engine",
            sa.String(length=32),
            nullable=False,
            server_default="TEMPORAL",
        ),
    )
    op.create_check_constraint(
        "ck_sync_runs_execution_engine",
        "sync_runs",
        "execution_engine IN ('TEMPORAL', 'STREAM_DIRECT')",
    )


def downgrade() -> None:
    op.drop_constraint("ck_sync_runs_execution_engine", "sync_runs", type_="check")
    op.drop_column("sync_runs", "execution_engine")
