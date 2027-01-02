"""Add per-app canonical sync columns & indexes on premises, service_points, and grid_topology.

Revision ID: energy_0010
Revises: energy_0009
Create Date: 2027-01-01 08:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0010"
down_revision: str | Sequence[str] | None = "energy_0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES: tuple[tuple[str, str, str, str], ...] = (
    ("premises", "premise_code", "premises_premise_code_key", "uq_premises_primary_code"),
    (
        "service_points",
        "service_point_code",
        "service_points_service_point_code_key",
        "uq_service_points_primary_code",
    ),
    (
        "grid_topology",
        "service_point_code",
        "grid_topology_service_point_code_key",
        "uq_grid_topology_primary_sp_code",
    ),
)


def upgrade() -> None:
    for table, key_col, old_uq, primary_idx in _TABLES:
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {old_uq}")
        op.add_column(table, sa.Column("group_id", sa.String(length=64), nullable=True))
        op.add_column(table, sa.Column("external_entity_id", sa.String(length=256), nullable=True))
        op.add_column(
            table,
            sa.Column("is_primary", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        )
        op.add_column(
            table,
            sa.Column(
                "record_lifecycle_state",
                sa.String(length=24),
                nullable=False,
                server_default="ACTIVE",
            ),
        )
        op.create_check_constraint(
            f"ck_{table}_record_lifecycle_state",
            table,
            "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
        )
        op.create_index(f"ix_{table}_{key_col}", table, [key_col])
        op.create_index(f"ix_{table}_group_id", table, ["group_id"])
        op.create_index(f"ix_{table}_record_lifecycle_state", table, ["record_lifecycle_state"])
        op.create_index(f"ix_{table}_group_connection", table, ["group_id", "source_connection_id"])
        op.create_index(
            f"uq_{table}_connection_external",
            table,
            ["source_connection_id", "external_entity_id"],
            unique=True,
            postgresql_where=sa.text(
                "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
            ),
        )
        op.create_index(
            primary_idx,
            table,
            [key_col],
            unique=True,
            postgresql_where=sa.text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
        )


def downgrade() -> None:
    for table, key_col, old_uq, primary_idx in reversed(_TABLES):
        op.drop_index(primary_idx, table_name=table)
        op.drop_index(f"uq_{table}_connection_external", table_name=table)
        op.drop_index(f"ix_{table}_group_connection", table_name=table)
        op.drop_index(f"ix_{table}_record_lifecycle_state", table_name=table)
        op.drop_index(f"ix_{table}_group_id", table_name=table)
        op.drop_index(f"ix_{table}_{key_col}", table_name=table)
        op.drop_constraint(f"ck_{table}_record_lifecycle_state", table, type_="check")
        for col in ("record_lifecycle_state", "is_primary", "external_entity_id", "group_id"):
            op.drop_column(table, col)
        op.create_unique_constraint(old_uq, table, [key_col])
