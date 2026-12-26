"""Drop vertical-specific utility_calendar_events table superseded by Layer-1 operational_calendar_events.

Revision ID: energy_0005
Revises: energy_0004
Create Date: 2026-12-25 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0005"
down_revision: str | Sequence[str] | None = "energy_0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_table("utility_calendar_events", if_exists=True)


def downgrade() -> None:
    op.create_table(
        "utility_calendar_events",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("event_date", sa.Date(), nullable=False),
        sa.Column("kind", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("scope_feeder_id", sa.String(length=128), nullable=True),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "kind IN ('PUBLIC_HOLIDAY', 'FESTIVAL', 'WEATHER_MORATORIUM', 'UTILITY_BLACKOUT')",
            name="ck_utility_calendar_events_kind",
        ),
        sa.CheckConstraint(
            "btrim(name) <> ''",
            name="ck_utility_calendar_events_name_non_blank",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_utility_calendar_events_event_date",
        "utility_calendar_events",
        ["event_date"],
    )
    op.create_index(
        "ix_utility_calendar_events_scope_feeder_id",
        "utility_calendar_events",
        ["scope_feeder_id"],
    )
    op.create_index(
        "ix_utility_calendar_events_date_active",
        "utility_calendar_events",
        ["event_date", "is_active"],
    )
