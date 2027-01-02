"""Platform Global Entity Map (GEM) crosswalk and cross-app EntitySyncRoute capability.

Root package eagerly exports ONLY workflow-sandbox-pure domain types; SQLAlchemy ORM models,
adapters, and session-provider repositories are lazily resolved via PEP 562 ``__getattr__``
so Temporal workflow sandboxes never import database or SQLAlchemy drivers.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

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

if TYPE_CHECKING:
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
    from entity_map.models import EntitySyncRouteRecord, GlobalEntityMapRecord
    from entity_map.ports import EntitySyncRouteRepositoryPort, GlobalEntityMapRepositoryPort
    from entity_map.route_adapters import SqlAlchemyEntitySyncRouteRepository

_LAZY_EXPORTS: dict[str, str] = {
    "DatabaseProviderEntitySyncRouteRepository": "entity_map.db_provider",
    "DatabaseProviderGlobalEntityMapRepository": "entity_map.db_provider",
    "EntitySyncRouteRecord": "entity_map.models",
    "EntitySyncRouteRepositoryPort": "entity_map.ports",
    "GlobalEntityMapRecord": "entity_map.models",
    "GlobalEntityMapRepositoryPort": "entity_map.ports",
    "SqlAlchemyEntitySyncRouteRepository": "entity_map.route_adapters",
    "SqlAlchemyGlobalEntityMapRepository": "entity_map.adapters",
    "apply_gem_reassignment": "entity_map._mappers",
    "apply_gem_sync_update": "entity_map._mappers",
    "gem_conflict_error": "entity_map._mappers",
    "gem_entry_to_domain": "entity_map._mappers",
    "gem_entry_to_record": "entity_map._mappers",
    "gem_entry_to_values": "entity_map._mappers",
    "gem_not_found_error": "entity_map._mappers",
    "route_to_domain": "entity_map._mappers",
    "validate_gem_upsert": "entity_map._mappers",
}


def __getattr__(name: str) -> object:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module 'entity_map' has no attribute {name!r}")
    mod = importlib.import_module(target)
    return mod.__dict__[name]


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
