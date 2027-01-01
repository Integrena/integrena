"""Platform Global Entity Map (GEM) crosswalk and cross-app EntitySyncRoute capability."""

from entity_map._mappers import (
    apply_gem_reassignment,
    apply_gem_sync_update,
    gem_conflict_error,
    gem_entry_to_domain,
    gem_entry_to_record,
    gem_entry_to_values,
    gem_not_found_error,
    route_to_domain,
    validate_gem_upsert,
)
from entity_map.adapters import SqlAlchemyGlobalEntityMapRepository
from entity_map.db_provider import (
    DatabaseProviderEntitySyncRouteRepository,
    DatabaseProviderGlobalEntityMapRepository,
)
from entity_map.domain import (
    ConflictEvaluationResult,
    ConflictPolicy,
    ConflictResolutionDecision,
    EntityMapIdPrefix,
    EntitySyncDispatchMode,
    EntitySyncRoute,
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    SyncDirection,
    compute_route_projected_hash,
    evaluate_sync_conflict,
    project_synced_fields,
)
from entity_map.models import EntitySyncRouteRecord, GlobalEntityMapRecord
from entity_map.ports import EntitySyncRouteRepositoryPort, GlobalEntityMapRepositoryPort
from entity_map.route_adapters import SqlAlchemyEntitySyncRouteRepository

__all__ = [
    "ConflictEvaluationResult",
    "ConflictPolicy",
    "ConflictResolutionDecision",
    "DatabaseProviderEntitySyncRouteRepository",
    "DatabaseProviderGlobalEntityMapRepository",
    "EntityMapIdPrefix",
    "EntitySyncDispatchMode",
    "EntitySyncRoute",
    "EntitySyncRouteRecord",
    "EntitySyncRouteRepositoryPort",
    "GemLifecycleState",
    "GemMatchStatus",
    "GemOperation",
    "GemSyncStatus",
    "GlobalEntityMapEntry",
    "GlobalEntityMapRecord",
    "GlobalEntityMapRepositoryPort",
    "SqlAlchemyEntitySyncRouteRepository",
    "SqlAlchemyGlobalEntityMapRepository",
    "SyncDirection",
    "apply_gem_reassignment",
    "apply_gem_sync_update",
    "compute_route_projected_hash",
    "evaluate_sync_conflict",
    "gem_conflict_error",
    "gem_entry_to_domain",
    "gem_entry_to_record",
    "gem_entry_to_values",
    "gem_not_found_error",
    "project_synced_fields",
    "route_to_domain",
    "validate_gem_upsert",
]
