"""Upgrade consumers & meter_assets for per-app canonical rows and Indian DISCOM lifecycles.

Revision ID: energy_0008
Revises: energy_0007
Create Date: 2026-12-31 20:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "energy_0008"
down_revision: str | Sequence[str] | None = "energy_0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # 1. consumers: per-app standardized rows + Indian DISCOM lifecycle statuses
    op.execute("ALTER TABLE consumers DROP CONSTRAINT IF EXISTS consumers_account_number_key")
    op.execute("ALTER TABLE consumers DROP CONSTRAINT IF EXISTS uq_consumers_account_number")
    op.drop_constraint("ck_consumers_lifecycle", "consumers", type_="check")
    op.execute(
        "UPDATE consumers SET lifecycle_status = 'PERMANENT_DISCONNECTED' "
        "WHERE lifecycle_status = 'MOVE_OUT'"
    )
    op.add_column("consumers", sa.Column("group_id", sa.String(length=64), nullable=True))
    op.add_column(
        "consumers", sa.Column("external_entity_id", sa.String(length=256), nullable=True)
    )
    op.add_column(
        "consumers",
        sa.Column("is_primary", sa.Boolean(), nullable=False, server_default=sa.text("true")),
    )
    op.add_column("consumers", sa.Column("tariff_category", sa.String(length=64), nullable=True))
    op.add_column(
        "consumers",
        sa.Column("sanctioned_load_kw", sa.Numeric(precision=12, scale=3), nullable=True),
    )
    op.add_column(
        "consumers",
        sa.Column(
            "record_lifecycle_state",
            sa.String(length=24),
            nullable=False,
            server_default="ACTIVE",
        ),
    )
    op.add_column(
        "consumers",
        sa.Column(
            "vendor_attributes_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.create_check_constraint(
        "ck_consumers_lifecycle",
        "consumers",
        "lifecycle_status IN ('PENDING', 'ACTIVE', 'TEMP_DISCONNECTED', "
        "'PERMANENT_DISCONNECTED', 'SUSPENDED', 'CLOSED')",
    )
    op.create_check_constraint(
        "ck_consumers_record_lifecycle_state",
        "consumers",
        "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
    )
    op.create_index("ix_consumers_account_number", "consumers", ["account_number"])
    op.create_index("ix_consumers_group_id", "consumers", ["group_id"])
    op.create_index("ix_consumers_record_lifecycle_state", "consumers", ["record_lifecycle_state"])
    op.create_index(
        "ix_consumers_group_connection", "consumers", ["group_id", "source_connection_id"]
    )
    op.create_index(
        "uq_consumers_connection_external",
        "consumers",
        ["source_connection_id", "external_entity_id"],
        unique=True,
        postgresql_where=sa.text(
            "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
        ),
    )
    op.create_index(
        "uq_consumers_primary_account",
        "consumers",
        ["account_number"],
        unique=True,
        postgresql_where=sa.text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
    )

    # 2. meter_assets: SCD Type-2 safe per-app standardized columns & partial unique index
    op.add_column("meter_assets", sa.Column("group_id", sa.String(length=64), nullable=True))
    op.add_column(
        "meter_assets", sa.Column("external_entity_id", sa.String(length=256), nullable=True)
    )
    op.add_column(
        "meter_assets",
        sa.Column("is_primary", sa.Boolean(), nullable=False, server_default=sa.text("true")),
    )
    op.execute("DROP INDEX IF EXISTS uq_meter_assets_current_serial")
    op.create_index(
        "uq_meter_assets_current_serial",
        "meter_assets",
        ["meter_serial"],
        unique=True,
        postgresql_where=sa.text("is_current = true AND is_primary = true"),
    )
    op.create_index(
        "uq_meter_assets_connection_external",
        "meter_assets",
        ["source_connection_id", "external_entity_id"],
        unique=True,
        postgresql_where=sa.text(
            "is_current = true AND source_connection_id IS NOT NULL "
            "AND external_entity_id IS NOT NULL"
        ),
    )
    op.create_index("ix_meter_assets_group_id", "meter_assets", ["group_id"])
    op.create_index(
        "ix_meter_assets_group_connection", "meter_assets", ["group_id", "source_connection_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_meter_assets_group_connection", table_name="meter_assets")
    op.drop_index("ix_meter_assets_group_id", table_name="meter_assets")
    op.drop_index("uq_meter_assets_connection_external", table_name="meter_assets")
    op.execute("DROP INDEX IF EXISTS uq_meter_assets_current_serial")
    op.create_index(
        "uq_meter_assets_current_serial",
        "meter_assets",
        ["meter_serial"],
        unique=True,
        postgresql_where=sa.text("is_current = true"),
    )
    for col in ("is_primary", "external_entity_id", "group_id"):
        op.drop_column("meter_assets", col)

    op.drop_index("uq_consumers_primary_account", table_name="consumers")
    op.drop_index("uq_consumers_connection_external", table_name="consumers")
    op.drop_index("ix_consumers_group_connection", table_name="consumers")
    op.drop_index("ix_consumers_record_lifecycle_state", table_name="consumers")
    op.drop_index("ix_consumers_group_id", table_name="consumers")
    op.drop_index("ix_consumers_account_number", table_name="consumers")
    op.drop_constraint("ck_consumers_record_lifecycle_state", "consumers", type_="check")
    op.drop_constraint("ck_consumers_lifecycle", "consumers", type_="check")
    op.execute(
        "UPDATE consumers SET lifecycle_status = 'MOVE_OUT' "
        "WHERE lifecycle_status IN ('TEMP_DISCONNECTED', 'PERMANENT_DISCONNECTED')"
    )
    op.create_check_constraint(
        "ck_consumers_lifecycle",
        "consumers",
        "lifecycle_status IN ('PENDING', 'ACTIVE', 'MOVE_OUT', 'SUSPENDED', 'CLOSED')",
    )
    for col in (
        "vendor_attributes_json",
        "record_lifecycle_state",
        "sanctioned_load_kw",
        "tariff_category",
        "is_primary",
        "external_entity_id",
        "group_id",
    ):
        op.drop_column("consumers", col)
    op.create_unique_constraint("consumers_account_number_key", "consumers", ["account_number"])
