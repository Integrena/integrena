"""Pure hexagonal domain package for Global Entity Map (GEM) and EntitySyncRoute policies."""

from entity_map.domain.entry import GlobalEntityMapEntry
from entity_map.domain.enums import (
    ConflictPolicy,
    EntityMapIdPrefix,
    EntitySyncDispatchMode,
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    SyncDirection,
)
from entity_map.domain.hashing import (
    ConflictEvaluationResult,
    ConflictResolutionDecision,
    compute_route_projected_hash,
    evaluate_sync_conflict,
    project_synced_fields,
)
from entity_map.domain.route import EntitySyncRoute

__all__ = [
    "ConflictEvaluationResult",
    "ConflictPolicy",
    "ConflictResolutionDecision",
    "EntityMapIdPrefix",
    "EntitySyncDispatchMode",
    "EntitySyncRoute",
    "GemLifecycleState",
    "GemMatchStatus",
    "GemOperation",
    "GemSyncStatus",
    "GlobalEntityMapEntry",
    "SyncDirection",
    "compute_route_projected_hash",
    "evaluate_sync_conflict",
    "project_synced_fields",
]
