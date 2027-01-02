"""Typed StrEnums for the Global Entity Map (GEM) and cross-app entity sync routes."""

from __future__ import annotations

from enum import StrEnum


class EntityMapIdPrefix(StrEnum):
    """Canonical entity ID prefixes for GEM crosswalks, groups, and sync routes."""

    GLOBAL_ENTITY_MAP = "ig_gem"
    ENTITY_GROUP = "ig_grp"
    ENTITY_SYNC_ROUTE = "ig_esr"


class GemLifecycleState(StrEnum):
    """Lifecycle state of a cross-system GEM mapping row (tombstone-safe CRUD)."""

    ACTIVE = "ACTIVE"
    DELETED = "DELETED"
    MERGED = "MERGED"
    ARCHIVED = "ARCHIVED"


class GemOperation(StrEnum):
    """Last CRUD or onboarding operation applied to a GEM mapping row."""

    INITIAL_SYNC = "INITIAL_SYNC"
    CREATE = "CREATE"
    UPDATE = "UPDATE"
    DELETE = "DELETE"


class GemSyncStatus(StrEnum):
    """Per-app outbound/inbound synchronization state on a GEM row."""

    SYNCED = "SYNCED"
    PENDING_CREATE = "PENDING_CREATE"
    PENDING_UPDATE = "PENDING_UPDATE"
    PENDING_DELETE = "PENDING_DELETE"
    FAILED = "FAILED"
    CONFLICT = "CONFLICT"


class GemMatchStatus(StrEnum):
    """Identity resolution state linking an external app record to a canonical group."""

    MATCHED = "MATCHED"
    UNMATCHED = "UNMATCHED"
    CONFLICT = "CONFLICT"


class SyncDirection(StrEnum):
    """Cross-app propagation direction for an EntitySyncRoute."""

    ONE_WAY = "ONE_WAY"
    TWO_WAY = "TWO_WAY"


class ConflictPolicy(StrEnum):
    """Tie-breaking strategy when two apps edit the same synced field concurrently."""

    FIELD_OWNERSHIP = "FIELD_OWNERSHIP"
    LAST_WRITE_WINS = "LAST_WRITE_WINS"
    PRIMARY_WINS = "PRIMARY_WINS"
    MANUAL_CONFLICT_QUEUE = "MANUAL_CONFLICT_QUEUE"


class EntitySyncDispatchMode(StrEnum):
    """Execution engine lane selected for outbound cross-app CRUD propagation."""

    FAST_STREAM = "FAST_STREAM"
    TEMPORAL_SAGA = "TEMPORAL_SAGA"


__all__ = [
    "ConflictPolicy",
    "EntityMapIdPrefix",
    "EntitySyncDispatchMode",
    "GemLifecycleState",
    "GemMatchStatus",
    "GemOperation",
    "GemSyncStatus",
    "SyncDirection",
]
