"""Pure GEM projection & endpoint resolution for Step-2 EntityOutboundSyncProcessor."""

from __future__ import annotations

from datetime import datetime

from connections import ConnectionSpec
from entity_map import (
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
)
from entity_sync.contracts import (
    PENDING_EXTERNAL_ID_PREFIX,
    EntitySyncOutboundIntent,
    SyncableEntityRecord,
)
from entity_sync.ports import SyncableEntityAdapterPort
from security import scrub_string_value
from seedwork import DomainError, Result

_MAX_ERROR_SUMMARY_CHARS = 500


def resolve_endpoint_path(
    adapter: SyncableEntityAdapterPort, intent: EntitySyncOutboundIntent, conn: ConnectionSpec
) -> str | None:
    """Resolve the outbound REST path for a target app from adapter.outbound_endpoints."""
    endpoints = adapter.outbound_endpoints
    for key in (intent.target_app_slug, conn.vendor, conn.slug):
        clean = key.strip().lower() if key else ""
        if clean and clean in endpoints:
            return endpoints[clean]
    return None


async def resolve_parent_target_external_id(
    gem_repo: GlobalEntityMapRepositoryPort, intent: EntitySyncOutboundIntent
) -> tuple[str | None, str | None]:
    """Resolve (target_external_id, parent_group_id) for required parent in target app (O(1))."""
    if (
        intent.operation is GemOperation.DELETE
        or not intent.required_parent_entity_type
        or not intent.required_parent_natural_key
    ):
        return None, None
    matches = await gem_repo.find_by_natural_key(
        entity_type=intent.required_parent_entity_type,
        natural_key=intent.required_parent_natural_key,
    )
    for entry in matches:
        if (
            entry.connection_id == intent.target_connection_id
            and entry.lifecycle_state is GemLifecycleState.ACTIVE
            and entry.sync_status is GemSyncStatus.SYNCED
        ):
            return entry.external_id, entry.group_id
    return None, None


def build_failed_target_gem(
    *,
    intent: EntitySyncOutboundIntent,
    existing: GlobalEntityMapEntry | None,
    error_code: str,
    error_summary: str,
    target_external_id: str | None,
    now_utc: datetime,
) -> Result[GlobalEntityMapEntry, DomainError]:
    """Build an updated or pending FAILED GEM row with scrubbed, bounded error summary."""
    safe_summary = scrub_string_value(error_summary)[:_MAX_ERROR_SUMMARY_CHARS]
    if existing is not None:
        return existing.with_sync_failure(
            error_code=error_code,
            error_summary=safe_summary,
            failed_at_utc=max(now_utc, existing.updated_at_utc),
            trace_id=intent.origin_trace_id,
        )
    pending_ext = (
        target_external_id
        or intent.target_external_id
        or f"{PENDING_EXTERNAL_ID_PREFIX}{intent.group_id}"
    )
    return GlobalEntityMapEntry.create(
        group_id=intent.group_id,
        entity_type=intent.entity_type,
        canonical_row_id=intent.group_id,
        connection_id=intent.target_connection_id,
        external_system=intent.target_app_slug,
        external_entity=intent.target_external_entity,
        external_id=pending_ext,
        natural_key=intent.natural_key or intent.group_id,
        is_origin=False,
        lifecycle_state=GemLifecycleState.ACTIVE,
        match_status=GemMatchStatus.MATCHED,
        sync_status=GemSyncStatus.FAILED,
        last_error_code=error_code,
        last_error_summary=safe_summary,
        last_operation=intent.operation,
        last_trace_id=intent.origin_trace_id,
        last_event_at_utc=intent.source_updated_at_utc,
        now_utc=now_utc,
    )


def build_synced_target_gem(
    *,
    intent: EntitySyncOutboundIntent,
    saved_target: SyncableEntityRecord,
    target_external_id: str,
    external_system: str,
    parent_group_id: str | None,
    existing_gem: GlobalEntityMapEntry | None,
    now_utc: datetime,
) -> Result[GlobalEntityMapEntry, DomainError]:
    """Build the target app's SYNCED GlobalEntityMapEntry after successful HTTP dispatch."""
    return GlobalEntityMapEntry.create(
        group_id=intent.group_id,
        entity_type=intent.entity_type,
        canonical_row_id=saved_target.id,
        connection_id=intent.target_connection_id,
        external_system=external_system,
        external_entity=intent.target_external_entity,
        external_id=target_external_id,
        natural_key=saved_target.natural_key,
        parent_group_id=parent_group_id or (existing_gem.parent_group_id if existing_gem else None),
        is_origin=False,
        lifecycle_state=(
            GemLifecycleState.DELETED
            if intent.operation is GemOperation.DELETE
            else GemLifecycleState.ACTIVE
        ),
        match_status=GemMatchStatus.MATCHED,
        sync_status=GemSyncStatus.SYNCED,
        last_synced_hash=intent.projected_hash,
        last_operation=intent.operation,
        last_trace_id=intent.origin_trace_id,
        last_error_code=None,
        last_error_summary=None,
        last_event_at_utc=intent.source_updated_at_utc,
        last_synced_at_utc=now_utc,
        now_utc=now_utc,
        entry_id=existing_gem.id if existing_gem else None,
    )


__all__ = [
    "build_failed_target_gem",
    "build_synced_target_gem",
    "resolve_endpoint_path",
    "resolve_parent_target_external_id",
]
