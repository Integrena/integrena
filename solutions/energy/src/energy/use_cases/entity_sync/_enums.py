"""Typed constants and StrEnums for GOLD Hub-and-Spoke Entity Sync."""

from __future__ import annotations

from enum import StrEnum

ENTITY_SYNC_INBOUND_TOPIC = "integrena.entity_sync.inbound"
ENTITY_SYNC_INBOUND_CONSUMER_GROUP = "integrena-entity-sync-inbound-v1"
ENTITY_SYNC_INBOUND_TRIGGER_NAME = "entity_sync_inbound_ingest"
ENTITY_SYNC_OUTBOUND_TOPIC = "integrena.entity_sync.outbound"
ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP = "integrena-entity-sync-outbound-v1"
ENTITY_SYNC_OUTBOUND_TRIGGER_NAME = "entity_sync_outbound_dispatch"
ENTITY_SYNC_STREAM_TASK_QUEUE = "stream-direct"

WORKFLOW_CONSUMER_SYNC = "energy.ConsumerSyncWorkflow"
WORKFLOW_CONSUMER_INITIAL_PUSH = "energy.ConsumerInitialPushWorkflow"

ENTITY_SYNC_WORKFLOW_ID_PREFIX = "entity-sync:"
PENDING_EXTERNAL_ID_PREFIX = "pending:"
INITIAL_PUSH_DEFAULT_BATCH_SIZE = 200
INITIAL_PUSH_MAX_PAGES_PER_RUN = 10
OUTBOUND_FANOUT_MAX_CONCURRENCY = 8


class InboundSuppressionReason(StrEnum):
    """Explicit machine-readable reason why an inbound CRUD event skipped outbound fan-out."""

    INITIAL_DISCOVERY_MODE = "INITIAL_DISCOVERY_MODE"
    ECHO_LOOP_SUPPRESSED = "ECHO_LOOP_SUPPRESSED"
    TOMBSTONE_REJECTED = "TOMBSTONE_REJECTED"
    CONFLICT_HELD = "CONFLICT_HELD"
    NO_ACTIVE_ROUTES = "NO_ACTIVE_ROUTES"


class EntitySyncIdPrefix(StrEnum):
    """ID prefixes for entity sync intents and workflows."""

    INTENT = "ig_esi"


class ConsumerTargetAppSlug(StrEnum):
    """Canonical DISCOM / AMISP app slugs registered for Consumer outbound REST sync."""

    SAP_ISU = "sap_isu"
    ORACLE_MDM = "oracle_mdm"
    OMS = "oms"
    CONSUMER_PORTAL = "consumer_portal"


class EntitySyncErrorCode(StrEnum):
    """Typed domain error codes emitted by the Entity Sync engine and routes."""

    INVALID_INBOUND_COMMAND = "INVALID_INBOUND_COMMAND"
    INVALID_SYNC_INTENT = "INVALID_SYNC_INTENT"
    ENTITY_GROUP_NOT_FOUND = "ENTITY_GROUP_NOT_FOUND"
    ENTITY_SYNC_ROUTE_NOT_FOUND = "ENTITY_SYNC_ROUTE_NOT_FOUND"
    INVALID_SYNC_ROUTE_ENUM = "INVALID_SYNC_ROUTE_ENUM"
    UPSTREAM_TARGET_AUTH_REJECTED = "UPSTREAM_TARGET_AUTH_REJECTED"
    TARGET_CONNECTION_NOT_FOUND = "TARGET_CONNECTION_NOT_FOUND"
    OUTBOUND_ADAPTER_NOT_REGISTERED = "OUTBOUND_ADAPTER_NOT_REGISTERED"
    INVALID_SANCTIONED_LOAD = "INVALID_SANCTIONED_LOAD"
    MISSING_CONSUMER_NAME = "MISSING_CONSUMER_NAME"
    INVALID_GROUP_MERGE = "INVALID_GROUP_MERGE"


__all__ = [
    "ENTITY_SYNC_INBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_INBOUND_TOPIC",
    "ENTITY_SYNC_INBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_OUTBOUND_TOPIC",
    "ENTITY_SYNC_OUTBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_STREAM_TASK_QUEUE",
    "ENTITY_SYNC_WORKFLOW_ID_PREFIX",
    "INITIAL_PUSH_DEFAULT_BATCH_SIZE",
    "INITIAL_PUSH_MAX_PAGES_PER_RUN",
    "OUTBOUND_FANOUT_MAX_CONCURRENCY",
    "PENDING_EXTERNAL_ID_PREFIX",
    "WORKFLOW_CONSUMER_INITIAL_PUSH",
    "WORKFLOW_CONSUMER_SYNC",
    "ConsumerTargetAppSlug",
    "EntitySyncErrorCode",
    "EntitySyncIdPrefix",
    "InboundSuppressionReason",
]
