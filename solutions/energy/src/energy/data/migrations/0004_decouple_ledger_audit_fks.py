"""Decouple Energy tables from append-only platform audit/ledger FKs & tune autovacuum.

Revision ID: energy_0004
Revises: energy_0003
Create Date: 2026-12-24 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0004"
down_revision: str | Sequence[str] | None = "energy_0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_DECOUPLED_FK_SPECS: tuple[tuple[str, str, str], ...] = (
    ("meter_assets", "source_event_id", "raw_event_audit"),
    ("consumers", "source_event_id", "raw_event_audit"),
    ("premises", "source_event_id", "raw_event_audit"),
    ("service_points", "source_event_id", "raw_event_audit"),
    ("meter_hes_bindings", "source_event_id", "raw_event_audit"),
    ("service_orders", "source_event_id", "raw_event_audit"),
    ("work_orders", "source_event_id", "raw_event_audit"),
    ("grid_topology", "source_event_id", "raw_event_audit"),
    ("device_command_batches", "raw_event_id", "raw_event_audit"),
    ("device_commands", "hes_delivery_ledger_id", "delivery_ledger"),
    ("device_commands", "mdm_callback_delivery_id", "delivery_ledger"),
    ("profile_read_batches", "raw_event_id", "raw_event_audit"),
    ("profile_read_commands", "delivery_ledger_id", "delivery_ledger"),
    ("profile_read_commands", "status_delivery_ledger_id", "delivery_ledger"),
)

_HIGH_CHURN_ENERGY_TABLES: tuple[str, ...] = (
    "meter_events",
    "device_commands",
    "profile_read_commands",
    "batch_manifests",
    "extraction_slices",
)


def _drop_single_col_fk(table: str, column: str, ref_table: str) -> None:
    op.execute(
        sa.text(
            f"""
            DO $$
            DECLARE
                fk_name text;
            BEGIN
                SELECT c.conname INTO fk_name
                FROM pg_constraint c
                JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
                WHERE c.conrelid = '{table}'::regclass
                  AND c.confrelid = '{ref_table}'::regclass
                  AND c.contype = 'f'
                  AND array_length(c.conkey, 1) = 1
                  AND a.attname = '{column}';
                IF fk_name IS NOT NULL THEN
                    EXECUTE format('ALTER TABLE {table} DROP CONSTRAINT %I', fk_name);
                END IF;
            END $$;
            """
        )
    )


def upgrade() -> None:
    for table, column, ref_table in _DECOUPLED_FK_SPECS:
        _drop_single_col_fk(table, column, ref_table)

    op.create_index(
        "ix_prb_raw_event_id",
        "profile_read_batches",
        ["raw_event_id"],
        if_not_exists=True,
    )
    op.create_index(
        "ix_prc_delivery_ledger_id",
        "profile_read_commands",
        ["delivery_ledger_id"],
        if_not_exists=True,
    )
    op.create_index(
        "ix_prc_status_delivery_ledger_id",
        "profile_read_commands",
        ["status_delivery_ledger_id"],
        if_not_exists=True,
    )

    for table in _HIGH_CHURN_ENERGY_TABLES:
        op.execute(
            sa.text(
                f"ALTER TABLE {table} SET ("
                "autovacuum_vacuum_scale_factor = 0.02, "
                "autovacuum_analyze_scale_factor = 0.01, "
                "fillfactor = 90)"
            )
        )


def downgrade() -> None:
    for table in reversed(_HIGH_CHURN_ENERGY_TABLES):
        op.execute(
            sa.text(
                f"ALTER TABLE {table} RESET ("
                "autovacuum_vacuum_scale_factor, "
                "autovacuum_analyze_scale_factor, "
                "fillfactor)"
            )
        )

    op.drop_index("ix_prc_status_delivery_ledger_id", table_name="profile_read_commands")
    op.drop_index("ix_prc_delivery_ledger_id", table_name="profile_read_commands")
    op.drop_index("ix_prb_raw_event_id", table_name="profile_read_batches")

    for table, column, ref_table in reversed(_DECOUPLED_FK_SPECS):
        op.create_foreign_key(
            f"{table}_{column}_fkey",
            table,
            ref_table,
            [column],
            ["id"],
            ondelete="SET NULL",
        )
