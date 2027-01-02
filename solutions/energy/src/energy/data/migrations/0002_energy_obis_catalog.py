"""OBIS Code Catalog table and idempotent Tier-1 electric AMI seed (dedicated cell, zero tenant_id).

Revision ID: energy_0002
Revises: energy_0001
Create Date: 2026-12-23 00:00:00+00:00
"""

from __future__ import annotations

import json
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from energy.domain.models.obis_catalog import OBIS_BUILTIN_ACTOR
from energy.domain.models.obis_seed import BUILTIN_OBIS_DEFINITIONS

revision: str = "energy_0002"
down_revision: str | Sequence[str] | None = "energy_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "obis_code_definitions",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("obis_code_canonical", sa.String(length=32), nullable=False),
        sa.Column("obis_code_dotted", sa.String(length=32), nullable=False),
        sa.Column("vendor_scope", sa.String(length=64), nullable=True),
        sa.Column("display_name", sa.String(length=160), nullable=False),
        sa.Column("plain_english_description", sa.Text(), nullable=False),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("reading_kind", sa.String(length=64), nullable=True),
        sa.Column("unit", sa.String(length=32), nullable=False),
        sa.Column("unit_label", sa.String(length=128), nullable=False),
        sa.Column("tariff_tier", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "applicable_profiles",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "is_diagnostic_sentinel",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "is_builtin",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "is_active",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "created_by",
            sa.String(length=128),
            nullable=False,
            server_default=OBIS_BUILTIN_ACTOR,
        ),
        sa.Column(
            "updated_by",
            sa.String(length=128),
            nullable=False,
            server_default=OBIS_BUILTIN_ACTOR,
        ),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint(
            "obis_code_canonical",
            "vendor_scope",
            name="uq_obis_code_scope",
            postgresql_nulls_not_distinct=True,
        ),
        sa.CheckConstraint(
            "category IN ('ENERGY', 'DEMAND', 'POWER_QUALITY', 'PROFILE', 'DIAGNOSTIC', 'EVENT')",
            name="ck_obis_code_definitions_category",
        ),
        sa.CheckConstraint(
            "tariff_tier >= 0 AND tariff_tier <= 255",
            name="ck_obis_code_definitions_tariff_tier",
        ),
        sa.CheckConstraint(
            "btrim(display_name) <> ''",
            name="ck_obis_code_definitions_display_name_non_blank",
        ),
        sa.CheckConstraint(
            "btrim(unit) <> ''",
            name="ck_obis_code_definitions_unit_non_blank",
        ),
    )
    op.create_index(
        "ix_obis_code_definitions_dotted", "obis_code_definitions", ["obis_code_dotted"]
    )
    op.create_index(
        "ix_obis_code_definitions_category_active",
        "obis_code_definitions",
        ["category", "is_active"],
    )
    op.create_index(
        "ix_obis_code_definitions_vendor_scope", "obis_code_definitions", ["vendor_scope"]
    )

    bind = op.get_bind()
    insert_sql = sa.text(
        """
        INSERT INTO obis_code_definitions (
            id, obis_code_canonical, obis_code_dotted, vendor_scope,
            display_name, plain_english_description, category, reading_kind,
            unit, unit_label, tariff_tier, applicable_profiles,
            is_diagnostic_sentinel, is_builtin, is_active,
            created_by, updated_by, created_at_utc, updated_at_utc
        ) VALUES (
            :id, :obis_code_canonical, :obis_code_dotted, :vendor_scope,
            :display_name, :plain_english_description, :category, :reading_kind,
            :unit, :unit_label, :tariff_tier, CAST(:applicable_profiles AS jsonb),
            :is_diagnostic_sentinel, :is_builtin, :is_active,
            :created_by, :updated_by, :created_at_utc, :updated_at_utc
        )
        ON CONFLICT (obis_code_canonical, vendor_scope) DO NOTHING
        """
    )
    rows = [
        {
            "id": item.id,
            "obis_code_canonical": item.obis_code_canonical,
            "obis_code_dotted": item.obis_code_dotted,
            "vendor_scope": item.vendor_scope,
            "display_name": item.display_name,
            "plain_english_description": item.plain_english_description,
            "category": item.category.value,
            "reading_kind": item.reading_kind,
            "unit": item.unit,
            "unit_label": item.unit_label,
            "tariff_tier": item.tariff_tier,
            "applicable_profiles": json.dumps(list(item.applicable_profiles)),
            "is_diagnostic_sentinel": item.is_diagnostic_sentinel,
            "is_builtin": item.is_builtin,
            "is_active": item.is_active,
            "created_by": item.created_by,
            "updated_by": item.updated_by,
            "created_at_utc": item.created_at_utc,
            "updated_at_utc": item.updated_at_utc,
        }
        for item in BUILTIN_OBIS_DEFINITIONS
    ]
    bind.execute(insert_sql, rows)


def downgrade() -> None:
    op.drop_index("ix_obis_code_definitions_vendor_scope", table_name="obis_code_definitions")
    op.drop_index("ix_obis_code_definitions_category_active", table_name="obis_code_definitions")
    op.drop_index("ix_obis_code_definitions_dotted", table_name="obis_code_definitions")
    op.drop_table("obis_code_definitions")
