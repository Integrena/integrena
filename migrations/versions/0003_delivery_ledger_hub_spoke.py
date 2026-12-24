"""Decouple delivery_ledger into hub-and-spoke entity reference + explicit contains_pii.

Revision ID: platform_0003
Revises: platform_0002
Create Date: 2026-12-24 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0003"
down_revision: str | Sequence[str] | None = "platform_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("ck_delivery_ledger_source_ref_type", "delivery_ledger", type_="check")
    op.drop_index("ix_delivery_ledger_source_ref", table_name="delivery_ledger")
    op.drop_index("ix_delivery_ledger_source_ref_id", table_name="delivery_ledger")

    op.alter_column(
        "delivery_ledger",
        "source_ref_type",
        new_column_name="entity_type",
        existing_type=sa.String(length=32),
        existing_nullable=False,
        nullable=True,
    )
    op.alter_column(
        "delivery_ledger",
        "source_ref_id",
        new_column_name="entity_id",
        existing_type=sa.String(length=128),
        existing_nullable=False,
        nullable=True,
    )
    op.add_column(
        "delivery_ledger",
        sa.Column(
            "contains_pii",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
    )

    op.create_check_constraint(
        "ck_delivery_ledger_entity_pair",
        "delivery_ledger",
        "(entity_type IS NULL AND entity_id IS NULL) "
        "OR (btrim(entity_type) <> '' AND btrim(entity_id) <> '')",
    )
    op.create_index(
        "ix_delivery_ledger_entity",
        "delivery_ledger",
        ["entity_type", "entity_id", "created_at_utc"],
    )
    op.create_index("ix_delivery_ledger_entity_id", "delivery_ledger", ["entity_id"])


def downgrade() -> None:
    op.drop_index("ix_delivery_ledger_entity_id", table_name="delivery_ledger")
    op.drop_index("ix_delivery_ledger_entity", table_name="delivery_ledger")
    op.drop_constraint("ck_delivery_ledger_entity_pair", "delivery_ledger", type_="check")

    op.drop_column("delivery_ledger", "contains_pii")
    op.execute(
        sa.text(
            "UPDATE delivery_ledger SET entity_type = 'UNLINKED', entity_id = id "
            "WHERE entity_type IS NULL OR entity_id IS NULL"
        )
    )
    op.alter_column(
        "delivery_ledger",
        "entity_type",
        new_column_name="source_ref_type",
        existing_type=sa.String(length=32),
        existing_nullable=True,
        nullable=False,
    )
    op.alter_column(
        "delivery_ledger",
        "entity_id",
        new_column_name="source_ref_id",
        existing_type=sa.String(length=128),
        existing_nullable=True,
        nullable=False,
    )

    op.create_check_constraint(
        "ck_delivery_ledger_source_ref_type",
        "delivery_ledger",
        "btrim(source_ref_type) <> ''",
    )
    op.create_index(
        "ix_delivery_ledger_source_ref",
        "delivery_ledger",
        ["source_ref_type", "source_ref_id", "created_at_utc"],
    )
    op.create_index("ix_delivery_ledger_source_ref_id", "delivery_ledger", ["source_ref_id"])
