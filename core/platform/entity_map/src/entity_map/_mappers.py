"""Pure ORM <-> Domain mappers and upsert validation helpers for entity_map."""

from __future__ import annotations

from entity_map.domain import (
    ConflictPolicy,
    EntitySyncDispatchMode,
    EntitySyncRoute,
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    SyncDirection,
)
from entity_map.models import EntitySyncRouteRecord, GlobalEntityMapRecord
from seedwork import ConflictError, DomainError, NotFoundError


def gem_entry_to_domain(record: GlobalEntityMapRecord) -> GlobalEntityMapEntry:
    return GlobalEntityMapEntry(
        id=record.id,
        group_id=record.group_id,
        entity_type=record.entity_type,
        canonical_row_id=record.canonical_row_id,
        connection_id=record.connection_id,
        external_system=record.external_system,
        external_entity=record.external_entity,
        external_id=record.external_id,
        natural_key=record.natural_key,
        parent_group_id=record.parent_group_id,
        is_origin=record.is_origin,
        lifecycle_state=GemLifecycleState(record.lifecycle_state),
        last_operation=GemOperation(record.last_operation),
        match_status=GemMatchStatus(record.match_status),
        sync_status=GemSyncStatus(record.sync_status),
        last_synced_hash=record.last_synced_hash,
        external_version=record.external_version,
        last_event_at_utc=record.last_event_at_utc,
        last_trace_id=record.last_trace_id,
        last_error_code=record.last_error_code,
        last_error_summary=record.last_error_summary,
        last_synced_at_utc=record.last_synced_at_utc,
        deleted_at_utc=record.deleted_at_utc,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def gem_entry_to_record(entry: GlobalEntityMapEntry) -> GlobalEntityMapRecord:
    return GlobalEntityMapRecord(
        id=entry.id,
        group_id=entry.group_id,
        entity_type=entry.entity_type,
        canonical_row_id=entry.canonical_row_id,
        connection_id=entry.connection_id,
        external_system=entry.external_system,
        external_entity=entry.external_entity,
        external_id=entry.external_id,
        natural_key=entry.natural_key,
        parent_group_id=entry.parent_group_id,
        is_origin=entry.is_origin,
        lifecycle_state=entry.lifecycle_state.value,
        last_operation=entry.last_operation.value,
        match_status=entry.match_status.value,
        sync_status=entry.sync_status.value,
        last_synced_hash=entry.last_synced_hash,
        external_version=entry.external_version,
        last_event_at_utc=entry.last_event_at_utc,
        last_trace_id=entry.last_trace_id,
        last_error_code=entry.last_error_code,
        last_error_summary=entry.last_error_summary,
        last_synced_at_utc=entry.last_synced_at_utc,
        deleted_at_utc=entry.deleted_at_utc,
        created_at_utc=entry.created_at_utc,
        updated_at_utc=entry.updated_at_utc,
    )


def gem_entry_to_values(entry: GlobalEntityMapEntry) -> dict[str, object]:
    return {
        "id": entry.id,
        "group_id": entry.group_id,
        "entity_type": entry.entity_type,
        "canonical_row_id": entry.canonical_row_id,
        "connection_id": entry.connection_id,
        "external_system": entry.external_system,
        "external_entity": entry.external_entity,
        "external_id": entry.external_id,
        "natural_key": entry.natural_key,
        "parent_group_id": entry.parent_group_id,
        "is_origin": entry.is_origin,
        "lifecycle_state": entry.lifecycle_state.value,
        "last_operation": entry.last_operation.value,
        "match_status": entry.match_status.value,
        "sync_status": entry.sync_status.value,
        "last_synced_hash": entry.last_synced_hash,
        "external_version": entry.external_version,
        "last_event_at_utc": entry.last_event_at_utc,
        "last_trace_id": entry.last_trace_id,
        "last_error_code": entry.last_error_code,
        "last_error_summary": entry.last_error_summary,
        "last_synced_at_utc": entry.last_synced_at_utc,
        "deleted_at_utc": entry.deleted_at_utc,
        "created_at_utc": entry.created_at_utc,
        "updated_at_utc": entry.updated_at_utc,
    }


def validate_gem_upsert(
    existing: GlobalEntityMapRecord, entry: GlobalEntityMapEntry
) -> DomainError | None:
    if (
        existing.lifecycle_state == GemLifecycleState.DELETED.value
        and entry.lifecycle_state is not GemLifecycleState.DELETED
    ):
        return ConflictError(
            code="GEM_TOMBSTONED_RESURRECTION_BLOCKED",
            message=(
                f"GEM mapping ({entry.connection_id}, {entry.external_entity}, {entry.external_id}) "
                "is tombstoned (DELETED) and cannot be resurrected by a late update."
            ),
            remediation_hint="Drop delayed retries for tombstoned entities.",
        )
    if entry.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_GEM_UPDATE",
            message=(
                f"Incoming GEM entry updated_at_utc ({entry.updated_at_utc.isoformat()}) "
                f"precedes persisted state ({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order GEM sync updates.",
        )
    return None


def apply_gem_sync_update(existing: GlobalEntityMapRecord, entry: GlobalEntityMapEntry) -> None:
    existing.group_id = entry.group_id
    existing.canonical_row_id = entry.canonical_row_id
    if entry.natural_key is not None:
        existing.natural_key = entry.natural_key
    if entry.parent_group_id is not None:
        existing.parent_group_id = entry.parent_group_id
    existing.lifecycle_state = entry.lifecycle_state.value
    existing.last_operation = entry.last_operation.value
    existing.match_status = entry.match_status.value
    existing.sync_status = entry.sync_status.value
    if entry.last_synced_hash is not None:
        existing.last_synced_hash = entry.last_synced_hash
        existing.last_synced_at_utc = entry.last_synced_at_utc
    if entry.external_version is not None:
        existing.external_version = entry.external_version
    if entry.last_event_at_utc is not None:
        existing.last_event_at_utc = entry.last_event_at_utc
    if entry.last_trace_id is not None:
        existing.last_trace_id = entry.last_trace_id
    existing.last_error_code = entry.last_error_code
    existing.last_error_summary = entry.last_error_summary
    existing.deleted_at_utc = entry.deleted_at_utc
    existing.updated_at_utc = entry.updated_at_utc


def apply_gem_reassignment(
    existing: GlobalEntityMapRecord, reassigned: GlobalEntityMapEntry
) -> None:
    existing.external_id = reassigned.external_id
    existing.last_synced_hash = reassigned.last_synced_hash
    existing.last_synced_at_utc = reassigned.last_synced_at_utc
    existing.updated_at_utc = reassigned.updated_at_utc


def gem_conflict_error(
    *,
    entity_type: str,
    connection_id: str,
    external_id: str,
    constraint_name: str | None = None,
) -> DomainError:
    return ConflictError(
        code="GEM_CONFLICT",
        message=(
            f"GEM external_id '{external_id}' for connection '{connection_id}' "
            f"({entity_type}) violates '{constraint_name or 'unique'}'."
        ),
        remediation_hint="Inspect global_entity_map for conflicting cross-system ID assignments.",
    )


def gem_not_found_error(*, entry_id: str) -> DomainError:
    return NotFoundError(
        code="GEM_NOT_FOUND",
        message=f"No GEM mapping found with id '{entry_id}'.",
        remediation_hint="Create the initial GEM mapping via upsert() before reassigning.",
    )


def route_to_domain(record: EntitySyncRouteRecord) -> EntitySyncRoute:
    owners = tuple(sorted((str(k), str(v)) for k, v in (record.field_owners_json or {}).items()))
    return EntitySyncRoute(
        id=record.id,
        name=record.name,
        entity_type=record.entity_type,
        source_connection_id=record.source_connection_id,
        target_connection_id=record.target_connection_id,
        sync_direction=SyncDirection(record.sync_direction),
        allowed_operations=tuple(GemOperation(op) for op in record.allowed_operations_json),
        synced_fields=tuple(str(f) for f in record.synced_fields_json),
        field_owners=owners,
        conflict_policy=ConflictPolicy(record.conflict_policy),
        dispatch_mode=EntitySyncDispatchMode(record.dispatch_mode),
        parent_entity_type=record.parent_entity_type,
        is_enabled=record.is_enabled,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


__all__ = [
    "apply_gem_reassignment",
    "apply_gem_sync_update",
    "gem_conflict_error",
    "gem_entry_to_domain",
    "gem_entry_to_record",
    "gem_entry_to_values",
    "gem_not_found_error",
    "route_to_domain",
    "validate_gem_upsert",
]
