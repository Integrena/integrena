"""Pure immutable entity sync record, parent link, outcome, and initial-push DTOs."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from entity_map.domain import GemSyncStatus
from entity_sync._enums import INITIAL_PUSH_DEFAULT_BATCH_SIZE, InboundSuppressionReason
from seedwork import JsonDict


@dataclass(frozen=True)
class ParentEntityRef:
    """Optional parent entity dependency resolved in O(1) via GEM during outbound dispatch."""

    entity_type: str
    natural_key: str
    target_field_name: str
    display_label: str


@dataclass(frozen=True)
class SyncableEntityRecord:
    """Normalized representation of a per-app canonical entity row returned by an adapter."""

    id: str
    entity_type: str
    natural_key: str
    lifecycle_status: str
    record_lifecycle_state: str
    sync_fields: JsonDict
    group_id: str | None = None
    source_connection_id: str | None = None
    external_entity_id: str | None = None
    is_primary: bool = False
    updated_at_utc: datetime | None = None
    parent_ref: ParentEntityRef | None = None


@dataclass(frozen=True)
class EntityAppRowDto:
    """Transport-free cross-app record representation for GEM Explorer views & diffing."""

    id: str
    natural_key: str
    lifecycle_status: str
    record_lifecycle_state: str
    is_primary: bool
    fields: dict[str, str | None] = field(default_factory=dict)
    connection_id: str | None = None
    external_entity_id: str | None = None
    group_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def from_record(
        cls,
        record: SyncableEntityRecord,
        fields: dict[str, str | None],
    ) -> EntityAppRowDto:
        """Build a standardized cross-app row DTO from a canonical ``SyncableEntityRecord``."""
        return cls(
            id=record.id,
            connection_id=record.source_connection_id,
            external_entity_id=record.external_entity_id,
            group_id=record.group_id,
            is_primary=record.is_primary,
            natural_key=record.natural_key,
            lifecycle_status=record.lifecycle_status,
            record_lifecycle_state=record.record_lifecycle_state,
            fields=fields,
            updated_at_utc=record.updated_at_utc,
        )


@dataclass(frozen=True)
class OutboundDispatchOutcome:
    """Result returned by Step-2 EntityOutboundSyncProcessor for one target app."""

    route_id: str
    group_id: str
    entity_type: str
    target_connection_id: str
    target_external_id: str | None
    status: GemSyncStatus
    delivery_ledger_id: str | None
    error_code: str | None = None
    http_status_code: int | None = None
    requires_broker_nack: bool = False


@dataclass(frozen=True)
class EntityInitialPushInput:
    """Cursor-loop input for platform.EntityInitialPushWorkflow (seeds any entity type)."""

    entity_type: str
    route_id: str
    target_connection_id: str
    target_app_slug: str
    target_external_entity: str
    origin_trace_id: str
    after_record_id: str | None = None
    batch_size: int = INITIAL_PUSH_DEFAULT_BATCH_SIZE
    total_dispatched_so_far: int = 0
    total_failed_so_far: int = 0


@dataclass(frozen=True)
class EntityInitialPushResult:
    """Summary returned when platform.EntityInitialPushWorkflow completes all pages."""

    entity_type: str
    route_id: str
    target_connection_id: str
    total_dispatched: int
    total_failed: int


@dataclass(frozen=True)
class EntityInitialPushPageResult:
    """Single-page activity result returned to platform.EntityInitialPushWorkflow."""

    dispatched_count: int
    failed_count: int
    next_cursor_id: str | None
    has_more: bool


__all__ = [
    "EntityAppRowDto",
    "EntityInitialPushInput",
    "EntityInitialPushPageResult",
    "EntityInitialPushResult",
    "InboundSuppressionReason",
    "OutboundDispatchOutcome",
    "ParentEntityRef",
    "SyncableEntityRecord",
]
