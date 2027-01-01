"""SQLAlchemy 2.0 ORM models for global_entity_map and entity_sync_routes (leaf-pure)."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


class GlobalEntityMapRecord(Base):
    """Directionless hub-and-spoke GEM crosswalk (1 row per app per entity, 1-to-Many safe)."""

    __tablename__ = "global_entity_map"
    __table_args__ = (
        CheckConstraint("btrim(entity_type) <> ''", name="ck_gem_entity_type"),
        CheckConstraint("btrim(group_id) <> ''", name="ck_gem_group_id"),
        CheckConstraint("btrim(canonical_row_id) <> ''", name="ck_gem_canonical_row_id"),
        CheckConstraint("btrim(connection_id) <> ''", name="ck_gem_connection_id"),
        CheckConstraint("btrim(external_entity) <> ''", name="ck_gem_external_entity"),
        CheckConstraint(
            "lifecycle_state IN ('ACTIVE', 'DELETED', 'MERGED', 'ARCHIVED')",
            name="ck_gem_lifecycle_state",
        ),
        CheckConstraint(
            "last_operation IN ('INITIAL_SYNC', 'CREATE', 'UPDATE', 'DELETE')",
            name="ck_gem_last_operation",
        ),
        CheckConstraint(
            "match_status IN ('MATCHED', 'UNMATCHED', 'CONFLICT')",
            name="ck_gem_match_status",
        ),
        CheckConstraint(
            "sync_status IN ('SYNCED', 'PENDING_CREATE', 'PENDING_UPDATE', 'PENDING_DELETE', 'FAILED', 'CONFLICT')",
            name="ck_gem_sync_status",
        ),
        CheckConstraint(
            "(lifecycle_state = 'DELETED' AND deleted_at_utc IS NOT NULL) "
            "OR (lifecycle_state <> 'DELETED' AND deleted_at_utc IS NULL)",
            name="ck_gem_tombstone_timestamp",
        ),
        UniqueConstraint(
            "connection_id",
            "external_entity",
            "external_id",
            name="uq_gem_external_lookup",
        ),
        Index("ix_gem_group_lookup", "entity_type", "group_id", "connection_id"),
        Index("ix_gem_natural_key", "entity_type", "natural_key"),
        Index("ix_gem_canonical_row", "entity_type", "canonical_row_id"),
        Index("ix_gem_parent_group", "parent_group_id"),
        Index("ix_gem_last_trace", "last_trace_id"),
        Index(
            "ix_gem_failed_status",
            "sync_status",
            text("updated_at_utc DESC"),
            postgresql_where=text("sync_status IN ('FAILED', 'CONFLICT')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    group_id: Mapped[str] = mapped_column(String(64), nullable=False)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_row_id: Mapped[str] = mapped_column(String(128), nullable=False)
    connection_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    external_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    external_entity: Mapped[str] = mapped_column(String(128), nullable=False)
    external_id: Mapped[str] = mapped_column(String(256), nullable=False)
    natural_key: Mapped[str | None] = mapped_column(String(256))
    parent_group_id: Mapped[str | None] = mapped_column(String(64))
    is_origin: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    lifecycle_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default="ACTIVE", server_default="ACTIVE"
    )
    last_operation: Mapped[str] = mapped_column(
        String(16), nullable=False, default="CREATE", server_default="CREATE"
    )
    match_status: Mapped[str] = mapped_column(
        String(24), nullable=False, default="MATCHED", server_default="MATCHED"
    )
    sync_status: Mapped[str] = mapped_column(
        String(24), nullable=False, default="SYNCED", server_default="SYNCED"
    )
    last_synced_hash: Mapped[str | None] = mapped_column(String(64))
    external_version: Mapped[str | None] = mapped_column(String(128))
    last_event_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_trace_id: Mapped[str | None] = mapped_column(String(128))
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    last_error_summary: Mapped[str | None] = mapped_column(String(512))
    last_synced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deleted_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class EntitySyncRouteRecord(Base):
    """Cross-app propagation & conflict policy defining first-class App-to-App sync workflows."""

    __tablename__ = "entity_sync_routes"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="ck_entity_sync_routes_name"),
        CheckConstraint("btrim(entity_type) <> ''", name="ck_entity_sync_routes_entity_type"),
        CheckConstraint(
            "source_connection_id <> target_connection_id",
            name="ck_entity_sync_routes_distinct_conns",
        ),
        CheckConstraint(
            "sync_direction IN ('ONE_WAY', 'TWO_WAY')",
            name="ck_entity_sync_routes_direction",
        ),
        CheckConstraint(
            "conflict_policy IN ('FIELD_OWNERSHIP', 'LAST_WRITE_WINS', 'PRIMARY_WINS', 'MANUAL_CONFLICT_QUEUE')",
            name="ck_entity_sync_routes_conflict_policy",
        ),
        CheckConstraint(
            "dispatch_mode IN ('FAST_STREAM', 'TEMPORAL_SAGA')",
            name="ck_entity_sync_routes_dispatch_mode",
        ),
        UniqueConstraint(
            "entity_type",
            "source_connection_id",
            "target_connection_id",
            name="uq_entity_sync_routes_pair",
        ),
        Index("ix_entity_sync_routes_entity_enabled", "entity_type", "is_enabled"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    source_connection_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    target_connection_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    sync_direction: Mapped[str] = mapped_column(
        String(16), nullable=False, default="ONE_WAY", server_default="ONE_WAY"
    )
    allowed_operations_json: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        default=list,
        server_default=text('\'["CREATE","UPDATE","DELETE"]\'::jsonb'),
    )
    synced_fields_json: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    field_owners_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    conflict_policy: Mapped[str] = mapped_column(
        String(32), nullable=False, default="FIELD_OWNERSHIP", server_default="FIELD_OWNERSHIP"
    )
    dispatch_mode: Mapped[str] = mapped_column(
        String(24), nullable=False, default="FAST_STREAM", server_default="FAST_STREAM"
    )
    parent_entity_type: Mapped[str | None] = mapped_column(String(64))
    is_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


__all__ = ["EntitySyncRouteRecord", "GlobalEntityMapRecord"]
