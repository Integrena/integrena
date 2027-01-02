"""SQLAlchemy ORM tables for per-app canonical IEC 61968 CIM Premises and ServicePoints."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Numeric,
    String,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

import connections.models  # noqa: F401  # Registers connections on Base.metadata for Energy FKs
from database.base import Base, utc_now


class PremiseRecord(Base):
    """IEC 61968 CIM per-app canonical Premise linked across apps by ``group_id``."""

    __tablename__ = "premises"
    __table_args__ = (
        CheckConstraint("btrim(premise_code) <> ''", name="ck_premises_code_non_blank"),
        CheckConstraint(
            "premise_type IS NULL OR premise_type IN "
            "('RESIDENTIAL', 'COMMERCIAL', 'INDUSTRIAL', 'SUBSTATION')",
            name="ck_premises_type",
        ),
        CheckConstraint(
            "latitude IS NULL OR (latitude >= -90 AND latitude <= 90)",
            name="ck_premises_latitude_bounds",
        ),
        CheckConstraint(
            "longitude IS NULL OR (longitude >= -180 AND longitude <= 180)",
            name="ck_premises_longitude_bounds",
        ),
        CheckConstraint(
            "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
            name="ck_premises_record_lifecycle_state",
        ),
        Index(
            "uq_premises_connection_external",
            "source_connection_id",
            "external_entity_id",
            unique=True,
            postgresql_where=text(
                "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
            ),
        ),
        Index(
            "uq_premises_primary_code",
            "premise_code",
            unique=True,
            postgresql_where=text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
        ),
        Index("ix_premises_group_connection", "group_id", "source_connection_id"),
        Index("ix_premises_updated_at", text("updated_at_utc DESC"), "premise_code"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    premise_code: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    group_id: Mapped[str | None] = mapped_column(String(64), index=True)
    external_entity_id: Mapped[str | None] = mapped_column(String(256))
    is_primary: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    record_lifecycle_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    street_address: Mapped[str | None] = mapped_column(String(512))
    city: Mapped[str | None] = mapped_column(String(128))
    state_region: Mapped[str | None] = mapped_column(String(64))
    postal_code: Mapped[str | None] = mapped_column(String(32))
    country_code: Mapped[str] = mapped_column(
        String(8), nullable=False, default="US", server_default="US"
    )
    premise_type: Mapped[str | None] = mapped_column(String(32))
    latitude: Mapped[Decimal | None] = mapped_column(Numeric(9, 6))
    longitude: Mapped[Decimal | None] = mapped_column(Numeric(9, 6))
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(String(64), index=True)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class ServicePointRecord(Base):
    """IEC 61968 CIM per-app canonical ServicePoint linked across apps by ``group_id``."""

    __tablename__ = "service_points"
    __table_args__ = (
        CheckConstraint("btrim(service_point_code) <> ''", name="ck_service_points_code_non_blank"),
        CheckConstraint(
            "commodity_type IN ('ELECTRIC', 'GAS', 'WATER')",
            name="ck_service_points_commodity",
        ),
        CheckConstraint(
            "lifecycle_status IN ('PROVISIONED', 'ENERGIZED', 'DE_ENERGIZED', 'RETIRED')",
            name="ck_service_points_lifecycle",
        ),
        CheckConstraint(
            "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
            name="ck_service_points_record_lifecycle_state",
        ),
        Index(
            "uq_service_points_connection_external",
            "source_connection_id",
            "external_entity_id",
            unique=True,
            postgresql_where=text(
                "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
            ),
        ),
        Index(
            "uq_service_points_primary_code",
            "service_point_code",
            unique=True,
            postgresql_where=text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
        ),
        Index("ix_service_points_group_connection", "group_id", "source_connection_id"),
        Index("ix_service_points_updated_at", text("updated_at_utc DESC"), "service_point_code"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    service_point_code: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    group_id: Mapped[str | None] = mapped_column(String(64), index=True)
    external_entity_id: Mapped[str | None] = mapped_column(String(256))
    is_primary: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    record_lifecycle_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    premise_code: Mapped[str | None] = mapped_column(String(128), index=True)
    account_number: Mapped[str | None] = mapped_column(String(128), index=True)
    commodity_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ELECTRIC", server_default="ELECTRIC"
    )
    voltage_level: Mapped[str | None] = mapped_column(String(64))
    service_class: Mapped[str | None] = mapped_column(String(64))
    lifecycle_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ENERGIZED", server_default="ENERGIZED", index=True
    )
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(String(64), index=True)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


__all__ = ["PremiseRecord", "ServicePointRecord"]
