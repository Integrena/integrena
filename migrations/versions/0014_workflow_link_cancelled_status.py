"""Allow CANCELLED status on platform_workflow_links check constraint.

Revision ID: platform_0014
Revises: platform_0013
Create Date: 2027-01-01 22:05:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "platform_0014"
down_revision: str | Sequence[str] | None = "platform_0013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("ck_pwl_status_valid", "platform_workflow_links", type_="check")
    op.create_check_constraint(
        "ck_pwl_status_valid",
        "platform_workflow_links",
        "status IN ('WAITING', 'RUNNING', 'COMPLETED', 'FAILED', 'EXPIRED', 'CANCELLED', "
        "'LATE_SUPPRESSED')",
    )


def downgrade() -> None:
    op.drop_constraint("ck_pwl_status_valid", "platform_workflow_links", type_="check")
    op.execute("UPDATE platform_workflow_links SET status = 'EXPIRED' WHERE status = 'CANCELLED'")
    op.create_check_constraint(
        "ck_pwl_status_valid",
        "platform_workflow_links",
        "status IN ('WAITING', 'RUNNING', 'COMPLETED', 'FAILED', 'EXPIRED', 'LATE_SUPPRESSED')",
    )
