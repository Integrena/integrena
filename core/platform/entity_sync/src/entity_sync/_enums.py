"""Typed constants and StrEnums for industry-agnostic Hub-and-Spoke Entity Sync."""

from __future__ import annotations

from enum import StrEnum

ENTITY_SYNC_INBOUND_TOPIC = "integrena.entity_sync.inbound"
ENTITY_SYNC_INBOUND_CONSUMER_GROUP = "integrena-entity-sync-inbound-v1"
ENTITY_SYNC_INBOUND_TRIGGER_NAME = "entity_sync_inbound_ingest"
ENTITY_SYNC_OUTBOUND_TOPIC = "integrena.entity_sync.outbound"
ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP = "integrena-entity-sync-outbound-v1"
ENTITY_SYNC_OUTBOUND_TRIGGER_NAME = "entity_sync_outbound_dispatch"
ENTITY_SYNC_STREAM_TASK_QUEUE = "stream-direct"

WORKFLOW_CONNECTION_ENTITY_SYNC = "platform.ConnectionEntitySyncWorkflow"
ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC = "platform.execute_connection_entity_sync"
WORKFLOW_ENTITY_INITIAL_PUSH = "platform.EntityInitialPushWorkflow"
ACTIVITY_ENTITY_INITIAL_PUSH_PAGE = "platform.entity_sync.push_entity_page"

ENTITY_SYNC_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "entity_map.domain",
    "entity_sync._enums",
    "entity_sync._record_contracts",
    "entity_sync.connection_sync.contracts",
    "entity_sync.contracts",
)

ENTITY_SYNC_WORKFLOW_ID_PREFIX = "entity-sync:"
ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT = "initial-push"
HUB_SOURCE_CONNECTION_ID = "hub"
PREVIEW_GROUP_ID = "preview"
PENDING_EXTERNAL_ID_PREFIX = "pending:"
INITIAL_PUSH_DEFAULT_BATCH_SIZE = 200
INITIAL_PUSH_MAX_PAGES_PER_RUN = 10
OUTBOUND_FANOUT_MAX_CONCURRENCY = 8


def entity_initial_push_workflow_id_prefix(entity_type: str) -> str:
    """Return canonical Temporal workflow ID prefix for one entity type's Initial Push runs."""
    clean_slug = entity_type.strip().lower()
    return f"{ENTITY_SYNC_WORKFLOW_ID_PREFIX}{ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT}:{clean_slug}:"


def build_entity_initial_push_workflow_id(
    *, entity_type: str, route_id: str, origin_trace_id: str
) -> str:
    """Build deterministic entity-scoped Temporal workflow ID for EntityInitialPushWorkflow."""
    return f"{entity_initial_push_workflow_id_prefix(entity_type)}{route_id}:{origin_trace_id}"


class InboundSuppressionReason(StrEnum):
    """Explicit machine-readable reason why an inbound CRUD event skipped outbound fan-out."""

    INITIAL_DISCOVERY_MODE = "INITIAL_DISCOVERY_MODE"
    ECHO_LOOP_SUPPRESSED = "ECHO_LOOP_SUPPRESSED"
    TOMBSTONE_REJECTED = "TOMBSTONE_REJECTED"
    CONFLICT_HELD = "CONFLICT_HELD"
    NO_ACTIVE_ROUTES = "NO_ACTIVE_ROUTES"


class EntitySyncIdPrefix(StrEnum):
    """ID prefixes for entity sync intents."""

    INTENT = "ig_esi"


class EntitySyncAuditAction(StrEnum):
    """Platform-owned operator audit actions for GEM Explorer & Entity Sync Route management."""

    ENTITY_MAP_PII_READ = "ENTITY_MAP_PII_READ"
    ENTITY_MAP_GROUP_MERGE = "ENTITY_MAP_GROUP_MERGE"
    ENTITY_SYNC_ROUTE_UPSERT = "ENTITY_SYNC_ROUTE_UPSERT"
    ENTITY_SYNC_ROUTE_TOGGLE = "ENTITY_SYNC_ROUTE_TOGGLE"
    ENTITY_SYNC_ROUTE_DELETE = "ENTITY_SYNC_ROUTE_DELETE"
    ENTITY_SYNC_INITIAL_PUSH = "ENTITY_SYNC_INITIAL_PUSH"


class EntitySyncErrorCode(StrEnum):
    """Typed domain error codes emitted by the platform Entity Sync engine."""

    INVALID_INBOUND_COMMAND = "INVALID_INBOUND_COMMAND"
    INVALID_SYNC_INTENT = "INVALID_SYNC_INTENT"
    UNSUPPORTED_ENTITY_TYPE = "UNSUPPORTED_ENTITY_TYPE"
    ENTITY_GROUP_NOT_FOUND = "ENTITY_GROUP_NOT_FOUND"
    ENTITY_SYNC_ROUTE_NOT_FOUND = "ENTITY_SYNC_ROUTE_NOT_FOUND"
    INVALID_SYNC_ROUTE_ENUM = "INVALID_SYNC_ROUTE_ENUM"
    UPSTREAM_TARGET_AUTH_REJECTED = "UPSTREAM_TARGET_AUTH_REJECTED"
    TARGET_CONNECTION_NOT_FOUND = "TARGET_CONNECTION_NOT_FOUND"
    OUTBOUND_ENDPOINT_NOT_CONFIGURED = "OUTBOUND_ENDPOINT_NOT_CONFIGURED"
    PARENT_ENTITY_NOT_SYNCED = "PARENT_ENTITY_NOT_SYNCED"
    INVALID_GROUP_MERGE = "INVALID_GROUP_MERGE"


__all__ = [
    "ACTIVITY_ENTITY_INITIAL_PUSH_PAGE",
    "ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC",
    "ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT",
    "ENTITY_SYNC_INBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_INBOUND_TOPIC",
    "ENTITY_SYNC_INBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_OUTBOUND_TOPIC",
    "ENTITY_SYNC_OUTBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_PASSTHROUGH_MODULES",
    "ENTITY_SYNC_STREAM_TASK_QUEUE",
    "ENTITY_SYNC_WORKFLOW_ID_PREFIX",
    "HUB_SOURCE_CONNECTION_ID",
    "INITIAL_PUSH_DEFAULT_BATCH_SIZE",
    "INITIAL_PUSH_MAX_PAGES_PER_RUN",
    "OUTBOUND_FANOUT_MAX_CONCURRENCY",
    "PENDING_EXTERNAL_ID_PREFIX",
    "PREVIEW_GROUP_ID",
    "WORKFLOW_CONNECTION_ENTITY_SYNC",
    "WORKFLOW_ENTITY_INITIAL_PUSH",
    "EntitySyncAuditAction",
    "EntitySyncErrorCode",
    "EntitySyncIdPrefix",
    "InboundSuppressionReason",
    "build_entity_initial_push_workflow_id",
    "entity_initial_push_workflow_id_prefix",
]
