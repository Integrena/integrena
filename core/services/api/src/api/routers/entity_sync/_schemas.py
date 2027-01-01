"""Pydantic HTTP DTOs and industry-agnostic mappers for GEM Explorer & Entity Sync Routes."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from entity_map import EntitySyncRoute, GlobalEntityMapEntry
from entity_sync import EntityAppRowDto


class GemEntryResponse(BaseModel):
    id: str
    group_id: str
    entity_type: str
    canonical_row_id: str
    connection_id: str
    external_system: str
    external_entity: str
    external_id: str
    natural_key: str | None = None
    parent_group_id: str | None = None
    is_origin: bool
    lifecycle_state: str
    match_status: str
    sync_status: str
    last_synced_hash: str | None = None
    last_operation: str
    last_trace_id: str | None = None
    last_error_code: str | None = None
    last_error_summary: str | None = None
    last_event_at_utc: datetime | None = None
    last_synced_at_utc: datetime | None = None
    updated_at_utc: datetime


class EntityAppRowResponse(BaseModel):
    """Industry-agnostic per-app canonical record representation for cross-app GEM Explorer."""

    id: str
    connection_id: str | None = None
    external_entity_id: str | None = None
    group_id: str | None = None
    is_primary: bool
    natural_key: str
    lifecycle_status: str
    record_lifecycle_state: str
    fields: dict[str, str | None]
    updated_at_utc: datetime | None = None


class EntityFieldDiffResponse(BaseModel):
    field_name: str
    has_drift: bool
    values_by_connection: dict[str, str | None]


class EntityGroupDetailResponse(BaseModel):
    group_id: str
    entity_type: str
    natural_key: str | None = None
    gem_entries: list[GemEntryResponse]
    app_records: list[EntityAppRowResponse]
    field_diffs: list[EntityFieldDiffResponse]


class GemSearchListResponse(BaseModel):
    items: list[GemEntryResponse]
    total_count: int


class MergeEntityGroupsRequest(BaseModel):
    entity_type: str = Field(..., min_length=2, max_length=64)
    canonical_group_id: str = Field(..., min_length=3, max_length=64)
    duplicate_group_id: str = Field(..., min_length=3, max_length=64)
    reason: str = Field(..., min_length=5, max_length=500)


class MergeEntityGroupsResponse(BaseModel):
    entity_type: str
    canonical_group_id: str
    duplicate_group_id: str
    gem_rows_moved: int
    entity_rows_moved: int


class EntitySyncRouteResponse(BaseModel):
    id: str
    name: str
    entity_type: str
    source_connection_id: str
    target_connection_id: str
    sync_direction: str
    allowed_operations: list[str]
    synced_fields: list[str]
    conflict_policy: str
    field_owners: dict[str, str]
    dispatch_mode: str
    is_enabled: bool
    created_at_utc: datetime
    updated_at_utc: datetime


class EntitySyncRouteListResponse(BaseModel):
    items: list[EntitySyncRouteResponse]
    total_count: int


class CreateEntitySyncRouteRequest(BaseModel):
    name: str = Field(..., min_length=3, max_length=160)
    entity_type: str = Field(..., min_length=2, max_length=64)
    source_connection_id: str = Field(..., min_length=2, max_length=64)
    target_connection_id: str = Field(..., min_length=2, max_length=64)
    sync_direction: str = Field(default="ONE_WAY", min_length=3, max_length=24)
    allowed_operations: list[str] = Field(default_factory=lambda: ["CREATE", "UPDATE"])
    synced_fields: list[str] = Field(default_factory=list)
    conflict_policy: str = Field(default="FIELD_OWNERSHIP", min_length=3, max_length=32)
    field_owners: dict[str, str] = Field(default_factory=dict)
    dispatch_mode: str = Field(default="FAST_STREAM", min_length=3, max_length=24)
    is_enabled: bool = True
    reason: str = Field(default="Configured entity sync route", min_length=5, max_length=500)


class PatchEntitySyncRouteRequest(BaseModel):
    is_enabled: bool
    reason: str = Field(default="Updated entity sync route state", min_length=5, max_length=500)


class DeleteEntitySyncRouteResponse(BaseModel):
    route_id: str
    deleted: bool


class TriggerInitialPushRequest(BaseModel):
    target_app_slug: str = Field(..., min_length=2, max_length=64)
    target_external_entity: str = Field(..., min_length=2, max_length=128)
    batch_size: int = Field(default=200, ge=1, le=1000)
    reason: str = Field(default="Initial full push to target app", min_length=5, max_length=500)


class TriggerInitialPushResponse(BaseModel):
    entity_type: str
    route_id: str
    workflow_id: str
    origin_trace_id: str


def to_gem_entry_response(entry: GlobalEntityMapEntry) -> GemEntryResponse:
    return GemEntryResponse(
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
        match_status=entry.match_status.value,
        sync_status=entry.sync_status.value,
        last_synced_hash=entry.last_synced_hash,
        last_operation=entry.last_operation.value,
        last_trace_id=entry.last_trace_id,
        last_error_code=entry.last_error_code,
        last_error_summary=entry.last_error_summary,
        last_event_at_utc=entry.last_event_at_utc,
        last_synced_at_utc=entry.last_synced_at_utc,
        updated_at_utc=entry.updated_at_utc,
    )


def to_entity_app_row_response(row: EntityAppRowDto) -> EntityAppRowResponse:
    return EntityAppRowResponse(
        id=row.id,
        connection_id=row.connection_id,
        external_entity_id=row.external_entity_id,
        group_id=row.group_id,
        is_primary=row.is_primary,
        natural_key=row.natural_key,
        lifecycle_status=row.lifecycle_status,
        record_lifecycle_state=row.record_lifecycle_state,
        fields=dict(row.fields),
        updated_at_utc=row.updated_at_utc,
    )


def compute_entity_field_diffs(
    rows: list[EntityAppRowResponse],
) -> list[EntityFieldDiffResponse]:
    ordered_keys: list[str] = list(dict.fromkeys(k for r in rows for k in r.fields))
    diffs: list[EntityFieldDiffResponse] = []
    for fname in ordered_keys:
        values = {row.connection_id or row.id: row.fields.get(fname) for row in rows}
        distinct = {v for v in values.values() if v is not None}
        diffs.append(
            EntityFieldDiffResponse(
                field_name=fname,
                has_drift=len(distinct) > 1,
                values_by_connection=values,
            )
        )
    return diffs


def to_sync_route_response(route: EntitySyncRoute) -> EntitySyncRouteResponse:
    return EntitySyncRouteResponse(
        id=route.id,
        name=route.name,
        entity_type=route.entity_type,
        source_connection_id=route.source_connection_id,
        target_connection_id=route.target_connection_id,
        sync_direction=route.sync_direction.value,
        allowed_operations=[op.value for op in route.allowed_operations],
        synced_fields=list(route.synced_fields),
        conflict_policy=route.conflict_policy.value,
        field_owners=route.field_owners_map,
        dispatch_mode=route.dispatch_mode.value,
        is_enabled=route.is_enabled,
        created_at_utc=route.created_at_utc,
        updated_at_utc=route.updated_at_utc,
    )


__all__ = [
    "CreateEntitySyncRouteRequest",
    "DeleteEntitySyncRouteResponse",
    "EntityAppRowResponse",
    "EntityFieldDiffResponse",
    "EntityGroupDetailResponse",
    "EntitySyncRouteListResponse",
    "EntitySyncRouteResponse",
    "GemEntryResponse",
    "GemSearchListResponse",
    "MergeEntityGroupsRequest",
    "MergeEntityGroupsResponse",
    "PatchEntitySyncRouteRequest",
    "TriggerInitialPushRequest",
    "TriggerInitialPushResponse",
    "compute_entity_field_diffs",
    "to_entity_app_row_response",
    "to_gem_entry_response",
    "to_sync_route_response",
]
