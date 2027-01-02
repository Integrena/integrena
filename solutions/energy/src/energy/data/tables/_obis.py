"""SQLAlchemy ORM table for the Energy OBIS Code Catalog (dedicated cell, zero tenant_id)."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now


class ObisCodeDefinitionRecord(Base):
    """Database-backed human-readable OBIS register definitions with optional vendor overrides."""

    __tablename__ = "obis_code_definitions"
    __table_args__ = (
        UniqueConstraint(
            "obis_code_canonical",
            "vendor_scope",
            name="uq_obis_code_scope",
            postgresql_nulls_not_distinct=True,
        ),
        CheckConstraint(
            "category IN ('ENERGY', 'DEMAND', 'POWER_QUALITY', 'PROFILE', 'DIAGNOSTIC', 'EVENT')",
            name="ck_obis_code_definitions_category",
        ),
        CheckConstraint(
            "tariff_tier >= 0 AND tariff_tier <= 255",
            name="ck_obis_code_definitions_tariff_tier",
        ),
        CheckConstraint(
            "btrim(display_name) <> ''",
            name="ck_obis_code_definitions_display_name_non_blank",
        ),
        CheckConstraint(
            "btrim(unit) <> ''",
            name="ck_obis_code_definitions_unit_non_blank",
        ),
        Index("ix_obis_code_definitions_dotted", "obis_code_dotted"),
        Index("ix_obis_code_definitions_category_active", "category", "is_active"),
        Index("ix_obis_code_definitions_vendor_scope", "vendor_scope"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    obis_code_canonical: Mapped[str] = mapped_column(String(32), nullable=False)
    obis_code_dotted: Mapped[str] = mapped_column(String(32), nullable=False)
    vendor_scope: Mapped[str | None] = mapped_column(String(64), nullable=True)
    display_name: Mapped[str] = mapped_column(String(160), nullable=False)
    plain_english_description: Mapped[str] = mapped_column(Text, nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    reading_kind: Mapped[str | None] = mapped_column(String(64), nullable=True)
    unit: Mapped[str] = mapped_column(String(32), nullable=False)
    unit_label: Mapped[str] = mapped_column(String(128), nullable=False)
    tariff_tier: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    applicable_profiles: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    is_diagnostic_sentinel: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    is_builtin: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_by: Mapped[str] = mapped_column(
        String(128), nullable=False, default="system:builtin", server_default="system:builtin"
    )
    updated_by: Mapped[str] = mapped_column(
        String(128), nullable=False, default="system:builtin", server_default="system:builtin"
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


__all__ = ["ObisCodeDefinitionRecord"]
