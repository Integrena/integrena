"""Add industry-agnostic operational_calendar_events table to Layer-1 platform schema.

Revision ID: platform_0005
Revises: platform_0004
Create Date: 2026-12-25 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0005"
down_revision: str | Sequence[str] | None = "platform_0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "operational_calendar_events",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("event_date", sa.Date(), nullable=False),
        sa.Column("kind", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("scope_key", sa.String(length=128), nullable=True),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "kind IN ('PUBLIC_HOLIDAY', 'OBSERVANCE', 'EMERGENCY_MORATORIUM', 'OPERATIONAL_BLACKOUT')",
            name="ck_operational_calendar_events_kind",
        ),
        sa.CheckConstraint(
            "btrim(name) <> ''",
            name="ck_operational_calendar_events_name_non_blank",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_operational_calendar_events_event_date",
        "operational_calendar_events",
        ["event_date"],
    )
    op.create_index(
        "ix_operational_calendar_events_scope_key",
        "operational_calendar_events",
        ["scope_key"],
    )
    op.create_index(
        "ix_operational_calendar_events_date_active",
        "operational_calendar_events",
        ["event_date", "is_active"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_operational_calendar_events_date_active",
        table_name="operational_calendar_events",
    )
    op.drop_index(
        "ix_operational_calendar_events_scope_key",
        table_name="operational_calendar_events",
    )
    op.drop_index(
        "ix_operational_calendar_events_event_date",
        table_name="operational_calendar_events",
    )
    op.drop_table("operational_calendar_events")
