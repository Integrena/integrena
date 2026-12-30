"""Add AWAITING_HES_DATA status and hes_job_id correlation column to profile read tables.

Revision ID: energy_0007
Revises: energy_0006
Create Date: 2026-12-30 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0007"
down_revision: str | Sequence[str] | None = "energy_0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("ck_prb_status", "profile_read_batches", type_="check")
    op.create_check_constraint(
        "ck_prb_status",
        "profile_read_batches",
        "status IN ('RECEIVED', 'PROCESSING', 'AWAITING_HES_DATA', "
        "'COMPLETED', 'PARTIAL', 'FAILED', 'EXPIRED')",
    )
    op.drop_constraint("ck_prc_status", "profile_read_commands", type_="check")
    op.create_check_constraint(
        "ck_prc_status",
        "profile_read_commands",
        "status IN ('PENDING', 'DISPATCHING', 'RETRY_SCHEDULED', 'AWAITING_HES_DATA', "
        "'SUCCESS', 'PARTIAL_SUCCESS', 'NO_DATA', 'FAILED', 'EXPIRED')",
    )
    op.add_column(
        "profile_read_commands",
        sa.Column("hes_job_id", sa.String(length=160), nullable=True),
    )
    op.create_index(
        "uq_prc_vendor_hes_job_id",
        "profile_read_commands",
        ["hes_vendor", "hes_job_id"],
        unique=True,
        postgresql_where=sa.text("hes_job_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_prc_vendor_hes_job_id", table_name="profile_read_commands", if_exists=True)
    op.drop_column("profile_read_commands", "hes_job_id")
    op.drop_constraint("ck_prc_status", "profile_read_commands", type_="check")
    op.create_check_constraint(
        "ck_prc_status",
        "profile_read_commands",
        "status IN ('PENDING', 'DISPATCHING', 'RETRY_SCHEDULED', 'SUCCESS', "
        "'PARTIAL_SUCCESS', 'NO_DATA', 'FAILED', 'EXPIRED')",
    )
    op.drop_constraint("ck_prb_status", "profile_read_batches", type_="check")
    op.create_check_constraint(
        "ck_prb_status",
        "profile_read_batches",
        "status IN ('RECEIVED', 'PROCESSING', 'COMPLETED', 'PARTIAL', 'FAILED', 'EXPIRED')",
    )
