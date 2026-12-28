"""Add platform trace_record_links table for per-run record lineage.

Revision ID: platform_0007
Revises: platform_0006
Create Date: 2026-12-27 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0007"
down_revision: str | Sequence[str] | None = "platform_0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "trace_record_links",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("trace_id", sa.String(length=128), nullable=False),
        sa.Column("entity_key", sa.String(length=64), nullable=False),
        sa.Column("record_id", sa.String(length=128), nullable=False),
        sa.Column("display_key", sa.String(length=255), nullable=False),
        sa.Column("secondary_key", sa.String(length=255), nullable=True),
        sa.Column("summary", sa.String(length=512), nullable=True),
        sa.Column("status", sa.String(length=64), nullable=True),
        sa.Column("delivery_status", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint(
            "trace_id",
            "entity_key",
            "record_id",
            name="uq_trace_record_links_trace_entity_record",
        ),
    )
    op.create_index("ix_trace_record_links_trace_id", "trace_record_links", ["trace_id"])
    op.create_index(
        "ix_trace_record_links_trace_created",
        "trace_record_links",
        ["trace_id", sa.text("created_at_utc DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "ix_trace_record_links_entity_record_created",
        "trace_record_links",
        ["entity_key", "record_id", sa.text("created_at_utc DESC")],
    )


def downgrade() -> None:
    op.drop_index("ix_trace_record_links_entity_record_created", table_name="trace_record_links")
    op.drop_index("ix_trace_record_links_trace_created", table_name="trace_record_links")
    op.drop_index("ix_trace_record_links_trace_id", table_name="trace_record_links")
    op.drop_table("trace_record_links")
