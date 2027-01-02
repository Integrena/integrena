"""SQLAlchemy ORM tables for Energy service orders, work orders, grid topology, and calendar."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

import connections.models  # noqa: F401  # Registers connections on Base.metadata for Energy FKs
from database.base import Base, utc_now
from seedwork import JsonDict


class ServiceOrderRecord(Base):
    """Authoritative canonical CIS service orders (Move-In/Out, Meter Swap, Connect/Disconnect)."""

    __tablename__ = "service_orders"
    __table_args__ = (
        CheckConstraint(
            "status IN ('RECEIVED', 'VALIDATED', 'DISPATCHED', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_service_orders_status",
        ),
        CheckConstraint(
            "order_type IN ('MOVE_IN', 'MOVE_OUT', 'METER_INSTALL', 'METER_SWAP', 'METER_RETIRE', 'REMOTE_CONNECT', 'REMOTE_DISCONNECT')",
            name="ck_service_orders_type",
        ),
        CheckConstraint(
            "(status = 'COMPLETED' AND completed_at_utc IS NOT NULL) "
            "OR (status <> 'COMPLETED' AND completed_at_utc IS NULL)",
            name="ck_service_orders_completion",
        ),
        CheckConstraint(
            "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
            name="ck_service_orders_record_lifecycle_state",
        ),
        Index(
            "uq_service_orders_connection_external",
            "source_connection_id",
            "external_entity_id",
            unique=True,
            postgresql_where=text(
                "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
            ),
        ),
        Index(
            "uq_service_orders_primary_external",
            "external_order_id",
            unique=True,
            postgresql_where=text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
        ),
        Index("ix_service_orders_group_connection", "group_id", "source_connection_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    group_id: Mapped[str | None] = mapped_column(String(64), index=True)
    external_entity_id: Mapped[str | None] = mapped_column(String(256))
    is_primary: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    record_lifecycle_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    external_order_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    service_point_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    order_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    meter_serial: Mapped[str | None] = mapped_column(String(128), index=True)
    premise_id: Mapped[str | None] = mapped_column(String(128))
    trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    source_event_id: Mapped[str | None] = mapped_column(String(64), index=True)
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    payload_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    requested_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    scheduled_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class WorkOrderRecord(Base):
    """Authoritative canonical field service work orders (Maximo / SAP PM / CIS)."""

    __tablename__ = "work_orders"
    __table_args__ = (
        CheckConstraint(
            "status IN ('OPEN', 'ASSIGNED', 'IN_PROGRESS', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_work_orders_status",
        ),
        CheckConstraint("priority >= 1 AND priority <= 5", name="ck_work_orders_priority"),
        CheckConstraint(
            "(status = 'COMPLETED' AND completed_at_utc IS NOT NULL) "
            "OR (status <> 'COMPLETED' AND completed_at_utc IS NULL)",
            name="ck_work_orders_completion",
        ),
        CheckConstraint(
            "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
            name="ck_work_orders_record_lifecycle_state",
        ),
        Index(
            "uq_work_orders_connection_external",
            "source_connection_id",
            "external_entity_id",
            unique=True,
            postgresql_where=text(
                "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
            ),
        ),
        Index(
            "uq_work_orders_primary_external",
            "external_work_order_id",
            unique=True,
            postgresql_where=text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
        ),
        Index("ix_work_orders_group_connection", "group_id", "source_connection_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    group_id: Mapped[str | None] = mapped_column(String(64), index=True)
    external_entity_id: Mapped[str | None] = mapped_column(String(256))
    is_primary: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    record_lifecycle_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    external_work_order_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    service_point_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    work_type: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=3, server_default="3")
    meter_serial: Mapped[str | None] = mapped_column(String(128), index=True)
    premise_id: Mapped[str | None] = mapped_column(String(128))
    assigned_crew: Mapped[str | None] = mapped_column(String(128))
    trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    source_event_id: Mapped[str | None] = mapped_column(String(64), index=True)
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    payload_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class GridTopologyRecord(Base):
    """GIS per-app canonical electrical connectivity linked across apps by ``group_id``."""

    __tablename__ = "grid_topology"
    __table_args__ = (
        CheckConstraint(
            "btrim(service_point_code) <> ''", name="ck_grid_topology_sp_code_non_blank"
        ),
        CheckConstraint(
            "phase_configuration IS NULL OR phase_configuration IN "
            "('A', 'B', 'C', 'AB', 'BC', 'CA', 'ABC')",
            name="ck_grid_topology_phase",
        ),
        CheckConstraint(
            "record_lifecycle_state IN ('ACTIVE', 'DELETED', 'ARCHIVED')",
            name="ck_grid_topology_record_lifecycle_state",
        ),
        Index(
            "uq_grid_topology_connection_external",
            "source_connection_id",
            "external_entity_id",
            unique=True,
            postgresql_where=text(
                "source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL"
            ),
        ),
        Index(
            "uq_grid_topology_primary_sp_code",
            "service_point_code",
            unique=True,
            postgresql_where=text("is_primary = true AND record_lifecycle_state = 'ACTIVE'"),
        ),
        Index("ix_grid_topology_group_connection", "group_id", "source_connection_id"),
        Index("ix_grid_topology_updated_at", text("updated_at_utc DESC"), "service_point_code"),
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
    substation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    feeder_id: Mapped[str | None] = mapped_column(String(128), index=True)
    transformer_id: Mapped[str | None] = mapped_column(String(128), index=True)
    phase_configuration: Mapped[str | None] = mapped_column(String(16))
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


__all__ = [
    "GridTopologyRecord",
    "ServiceOrderRecord",
    "WorkOrderRecord",
]
