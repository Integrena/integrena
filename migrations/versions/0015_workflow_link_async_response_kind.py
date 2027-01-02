"""Rename platform_workflow_links link_kind values from *_CALLBACK* to *_RESPONSE* (Pure V0).

Revision ID: platform_0015
Revises: platform_0014
Create Date: 2027-01-02 09:15:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0015"
down_revision: str | Sequence[str] | None = "platform_0014"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_index("uq_pwl_active_corr_key", table_name="platform_workflow_links")
    op.drop_constraint("ck_pwl_link_kind_valid", "platform_workflow_links", type_="check")
    op.execute(
        "UPDATE platform_workflow_links SET link_kind = 'ASYNC_RESPONSE' "
        "WHERE link_kind = 'ASYNC_CALLBACK'"
    )
    op.execute(
        "UPDATE platform_workflow_links SET link_kind = 'LATE_RESPONSE_SUPPRESSED' "
        "WHERE link_kind = 'LATE_CALLBACK_SUPPRESSED'"
    )
    op.create_check_constraint(
        "ck_pwl_link_kind_valid",
        "platform_workflow_links",
        "link_kind IN ('ASYNC_RESPONSE', 'CHILD_WORKFLOW', 'CONTINUATION', "
        "'EXPIRY_SWEEP', 'LATE_RESPONSE_SUPPRESSED', 'REPLAY')",
    )
    op.create_index(
        "uq_pwl_active_corr_key",
        "platform_workflow_links",
        ["module_name", "correlation_key"],
        unique=True,
        postgresql_where=sa.text("link_kind NOT IN ('LATE_RESPONSE_SUPPRESSED', 'REPLAY')"),
    )


def downgrade() -> None:
    op.drop_index("uq_pwl_active_corr_key", table_name="platform_workflow_links")
    op.drop_constraint("ck_pwl_link_kind_valid", "platform_workflow_links", type_="check")
    op.execute(
        "UPDATE platform_workflow_links SET link_kind = 'ASYNC_CALLBACK' "
        "WHERE link_kind = 'ASYNC_RESPONSE'"
    )
    op.execute(
        "UPDATE platform_workflow_links SET link_kind = 'LATE_CALLBACK_SUPPRESSED' "
        "WHERE link_kind = 'LATE_RESPONSE_SUPPRESSED'"
    )
    op.create_check_constraint(
        "ck_pwl_link_kind_valid",
        "platform_workflow_links",
        "link_kind IN ('ASYNC_CALLBACK', 'CHILD_WORKFLOW', 'CONTINUATION', "
        "'EXPIRY_SWEEP', 'LATE_CALLBACK_SUPPRESSED', 'REPLAY')",
    )
    op.create_index(
        "uq_pwl_active_corr_key",
        "platform_workflow_links",
        ["module_name", "correlation_key"],
        unique=True,
        postgresql_where=sa.text("link_kind NOT IN ('LATE_CALLBACK_SUPPRESSED', 'REPLAY')"),
    )
