"""Pure route conflict evaluation and outbound intent construction helper."""

from __future__ import annotations

from collections.abc import Mapping

from entity_map import (
    ConflictResolutionDecision,
    EntitySyncRoute,
    GemOperation,
    GlobalEntityMapEntry,
    compute_route_projected_hash,
    evaluate_sync_conflict,
)
from entity_sync.contracts import (
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    SyncableEntityRecord,
)
from entity_sync.ports import SyncableEntityAdapterPort
from seedwork import JsonDict


def build_route_outbound_intent(
    *,
    cmd: EntityCrudInboundCommand,
    adapter: SyncableEntityAdapterPort,
    route: EntitySyncRoute,
    group_id: str,
    canonical_fields: JsonDict,
    parent_ref: ParentEntityRef | None,
    target_conn_id: str,
    target_sibling: GlobalEntityMapEntry | None,
    target_record: SyncableEntityRecord | None,
    app_slug_by_connection_id: Mapping[str, str],
) -> tuple[EntitySyncOutboundIntent | None, bool]:
    """Evaluate echo hash & conflict policy for one route and return (intent, held_for_conflict)."""
    route_hash = compute_route_projected_hash(canonical_fields, route.synced_fields)
    if (
        cmd.operation is not GemOperation.DELETE
        and target_sibling is not None
        and target_sibling.last_synced_hash == route_hash
    ):
        return None, False
    if cmd.operation is GemOperation.DELETE:
        fields_to_send: JsonDict = {adapter.natural_key_field: cmd.natural_key}
    else:
        existing_fields = dict(target_record.sync_fields) if target_record is not None else {}
        route_fields = route.synced_fields or adapter.all_sync_fields
        conflict = evaluate_sync_conflict(
            policy=route.conflict_policy,
            incoming_fields={k: canonical_fields[k] for k in route_fields if k in canonical_fields},
            existing_fields={k: existing_fields[k] for k in route_fields if k in existing_fields},
            incoming_event_at_utc=cmd.source_updated_at_utc,
            existing_event_at_utc=(target_sibling.last_event_at_utc if target_sibling else None),
            incoming_is_primary=cmd.is_primary,
            field_owners=route.field_owners_map,
            incoming_connection_id=cmd.connection_id,
        )
        if conflict.decision is ConflictResolutionDecision.FLAG_CONFLICT:
            return None, True
        if conflict.decision is ConflictResolutionDecision.KEEP_EXISTING:
            return None, False
        fields_to_send = dict(conflict.winning_fields)
        fields_to_send[adapter.natural_key_field] = cmd.natural_key
        route_hash = compute_route_projected_hash(fields_to_send, route.synced_fields)
        if target_sibling is not None and target_sibling.last_synced_hash == route_hash:
            return None, False

    target_ext_entity = target_sibling.external_entity if target_sibling else cmd.external_entity
    target_slug = app_slug_by_connection_id.get(
        target_conn_id,
        target_sibling.external_system if target_sibling else target_conn_id,
    )
    intent = EntitySyncOutboundIntent.create(
        route_id=route.id,
        group_id=group_id,
        entity_type=cmd.entity_type,
        natural_key=cmd.natural_key,
        operation=cmd.operation,
        source_connection_id=cmd.connection_id,
        target_connection_id=target_conn_id,
        target_app_slug=target_slug,
        target_external_entity=target_ext_entity,
        target_external_id=target_sibling.external_id if target_sibling else None,
        canonical_fields=fields_to_send,
        projected_hash=route_hash,
        origin_trace_id=cmd.trace_id,
        source_updated_at_utc=cmd.source_updated_at_utc,
        source_workflow_id=cmd.source_workflow_id,
        parent_ref=parent_ref,
    )
    return intent, False


__all__ = ["build_route_outbound_intent"]
