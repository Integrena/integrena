"""Add per-app canonical sync columns & indexes on meter_assets, service_orders, and work_orders.

Revision ID: energy_0009
Revises: energy_0008
Create Date: 2027-01-01 06:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0009"
down_revision: str | Sequence[str] | None = "energy_0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # 1. meter_assets: CRUD tombstone lifecycle state (group_id/external_entity_id/is_primary added in energy_0008)
    op.add_column(
        "meter_assets",
        sa.Column(
            "record_lifecycle_state",
            sa.String(length=24),
            nullable=False,
            server_default="ACTIVE",
        ),
    )
    op.create_check_constraint(
        "ck_meter_assets_record_lifecycle_state",
        "meter_assets",
        "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
    )
    op.create_index(
        "ix_meter_assets_record_lifecycle_state",
        "meter_assets",
        ["record_lifecycle_state"],
    )

    # 2. service_orders: per-app standardized rows + partial unique indexes
    op.execute(
        "ALTER TABLE service_orders DROP CONSTRAINT IF EXISTS service_orders_external_order_id_key"
    )
    op.execute(
        "ALTER TABLE service_orders DROP CONSTRAINT IF EXISTS uq_service_orders_external_order_id"
    )
    op.add_column("service_orders", sa.Column("group_id", sa.String(length=64), nullable=True))
    op.add_column(
        "service_orders", sa.Column("external_entity_id", sa.String(length=256), nullable=True)
    )
    op.add_column(
        "service_orders",
        sa.Column("is_primary", sa.Boolean(), nullable=False, server_default=sa.text("true")),
    )
    op.add_column(
        "service_orders",
        sa.Column(
            "record_lifecycle_state",
            sa.String(length=24),
            nullable=False,
            server_default="ACTIVE",
        ),
    )
    op.create_check_constraint(
        "ck_service_orders_record_lifecycle_state",
        "service_orders",
        "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
    )
    op.create_index("ix_service_orders_external_order_id", "service_orders", ["external_order_id"])
    op.create_index("ix_service_orders_group_id", "service_orders", ["group_id"])
    op.create_index(
        "ix_service_orders_record_lifecycle_state",
        "service_orders",
        ["record_lifecycle_state"],
    )
    op.create_index(
        "ix_service_orders_group_connection",
        "service_orders",
        ["group_id", "source_connection_id"],
    )
    op.create_index(
        "uq_service_orders_connection_external",
        "service_orders",
        ["source_connection_id", "external_entity_id"],
        unique=True,
        postgresql_where=sa.text(
            "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
        ),
    )
    op.create_index(
        "uq_service_orders_primary_external",
        "service_orders",
        ["external_order_id"],
        unique=True,
        postgresql_where=sa.text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
    )

    # 3. work_orders: per-app standardized rows + partial unique indexes
    op.execute(
        "ALTER TABLE work_orders DROP CONSTRAINT IF EXISTS work_orders_external_work_order_id_key"
    )
    op.execute(
        "ALTER TABLE work_orders DROP CONSTRAINT IF EXISTS uq_work_orders_external_work_order_id"
    )
    op.add_column("work_orders", sa.Column("group_id", sa.String(length=64), nullable=True))
    op.add_column(
        "work_orders", sa.Column("external_entity_id", sa.String(length=256), nullable=True)
    )
    op.add_column(
        "work_orders",
        sa.Column("is_primary", sa.Boolean(), nullable=False, server_default=sa.text("true")),
    )
    op.add_column(
        "work_orders",
        sa.Column(
            "record_lifecycle_state",
            sa.String(length=24),
            nullable=False,
            server_default="ACTIVE",
        ),
    )
    op.create_check_constraint(
        "ck_work_orders_record_lifecycle_state",
        "work_orders",
        "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
    )
    op.create_index(
        "ix_work_orders_external_work_order_id", "work_orders", ["external_work_order_id"]
    )
    op.create_index("ix_work_orders_group_id", "work_orders", ["group_id"])
    op.create_index(
        "ix_work_orders_record_lifecycle_state",
        "work_orders",
        ["record_lifecycle_state"],
    )
    op.create_index(
        "ix_work_orders_group_connection",
        "work_orders",
        ["group_id", "source_connection_id"],
    )
    op.create_index(
        "uq_work_orders_connection_external",
        "work_orders",
        ["source_connection_id", "external_entity_id"],
        unique=True,
        postgresql_where=sa.text(
            "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
        ),
    )
    op.create_index(
        "uq_work_orders_primary_external",
        "work_orders",
        ["external_work_order_id"],
        unique=True,
        postgresql_where=sa.text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
    )


def downgrade() -> None:
    op.drop_index("uq_work_orders_primary_external", table_name="work_orders")
    op.drop_index("uq_work_orders_connection_external", table_name="work_orders")
    op.drop_index("ix_work_orders_group_connection", table_name="work_orders")
    op.drop_index("ix_work_orders_record_lifecycle_state", table_name="work_orders")
    op.drop_index("ix_work_orders_group_id", table_name="work_orders")
    op.drop_index("ix_work_orders_external_work_order_id", table_name="work_orders")
    op.drop_constraint("ck_work_orders_record_lifecycle_state", "work_orders", type_="check")
    for col in ("record_lifecycle_state", "is_primary", "external_entity_id", "group_id"):
        op.drop_column("work_orders", col)
    op.create_unique_constraint(
        "work_orders_external_work_order_id_key", "work_orders", ["external_work_order_id"]
    )

    op.drop_index("uq_service_orders_primary_external", table_name="service_orders")
    op.drop_index("uq_service_orders_connection_external", table_name="service_orders")
    op.drop_index("ix_service_orders_group_connection", table_name="service_orders")
    op.drop_index("ix_service_orders_record_lifecycle_state", table_name="service_orders")
    op.drop_index("ix_service_orders_group_id", table_name="service_orders")
    op.drop_index("ix_service_orders_external_order_id", table_name="service_orders")
    op.drop_constraint("ck_service_orders_record_lifecycle_state", "service_orders", type_="check")
    for col in ("record_lifecycle_state", "is_primary", "external_entity_id", "group_id"):
        op.drop_column("service_orders", col)
    op.create_unique_constraint(
        "service_orders_external_order_id_key", "service_orders", ["external_order_id"]
    )

    op.drop_index("ix_meter_assets_record_lifecycle_state", table_name="meter_assets")
    op.drop_constraint("ck_meter_assets_record_lifecycle_state", "meter_assets", type_="check")
    op.drop_column("meter_assets", "record_lifecycle_state")
