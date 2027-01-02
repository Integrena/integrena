"""Pure helpers resolving catalog targets and unified batch run scopes for entity-sync workflows."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from api.application.workflows.presentation import format_entity_label
from connections import (
    CONNECTION_SYNC_TAG,
    ConnectionEntityConfig,
    ConnectionSpec,
    SyncMode,
    schedule_id_for,
    sync_workflow_id_prefix_for,
)
from entity_sync import (
    WORKFLOW_ENTITY_INITIAL_PUSH,
    entity_initial_push_workflow_id_prefix,
)
from runtime import EntityDefinition
from temporal import (
    WorkflowBulkViewKind,
    WorkflowCatalogEntryDto,
    WorkflowEntityFilterDto,
    WorkflowExecutionSummary,
    WorkflowTriggerKind,
)


@dataclass(frozen=True)
class CatalogTarget:
    """Internal resolved target representing one workflow entry in the catalog projection."""

    workflow_type: str
    display_name: str
    tags: tuple[str, ...]
    trigger_kinds: tuple[WorkflowTriggerKind, ...]
    task_queue: str
    description: str
    entity_keys: tuple[str, ...]
    entity_filters: tuple[WorkflowEntityFilterDto, ...]
    bulk_view: WorkflowBulkViewKind | None
    is_system: bool
    connection_id: str | None = None
    connection_entity_id: str | None = None
    workflow_id_prefix: str | None = None
    schedule_id: str | None = None
    flow_group_key: str | None = None
    flow_group_label: str | None = None
    parent_workflow_type: str | None = None
    step_order: int = 0
    run_lookups: tuple[tuple[str, str | None], ...] = ()
    extra_schedule_ids: tuple[str, ...] = ()


def sync_mode_to_trigger_kind(mode: SyncMode) -> WorkflowTriggerKind:
    """Map a ConnectionEntityConfig SyncMode to its primary WorkflowTriggerKind."""
    if mode is SyncMode.SCHEDULED:
        return WorkflowTriggerKind.SCHEDULED
    return WorkflowTriggerKind.MANUAL


def build_connection_sync_targets(
    *,
    sync_workflow_type: str | None,
    base_task_queue: str,
    connections: Sequence[ConnectionSpec],
    entities: Sequence[ConnectionEntityConfig],
    entity_definitions: Sequence[EntityDefinition],
    owned_entity_keys: frozenset[str] = frozenset(),
) -> tuple[CatalogTarget, ...]:
    """Build catalog targets for enabled pull/scheduled connection syncs not owned by entity workflows."""
    if not sync_workflow_type or not connections or not entities:
        return ()
    conn_by_id = {conn.id: conn for conn in connections}
    defn_by_canonical = {defn.canonical_type.strip().upper(): defn for defn in entity_definitions}
    targets: list[CatalogTarget] = []
    for ent in entities:
        if not ent.is_enabled or ent.sync_mode is SyncMode.WEBHOOK:
            continue
        conn = conn_by_id.get(ent.connection_id)
        if conn is None:
            continue
        defn = defn_by_canonical.get(ent.canonical_entity_type.strip().upper())
        if defn is not None and defn.entity_key in owned_entity_keys:
            continue
        entity_label = format_entity_label(ent.source_entity_name)
        target_label = defn.label if defn is not None else entity_label
        schedule_id = ent.temporal_schedule_id or schedule_id_for(conn.id, ent.id)
        trigger_kind = sync_mode_to_trigger_kind(ent.sync_mode)
        targets.append(
            CatalogTarget(
                workflow_type=sync_workflow_type,
                display_name=f"{conn.name} → {entity_label}",
                tags=(CONNECTION_SYNC_TAG,),
                trigger_kinds=(trigger_kind,),
                task_queue=base_task_queue,
                description=(
                    f"Syncs {entity_label} from {conn.name} ({conn.vendor}) into canonical "
                    f"{target_label}."
                ),
                entity_keys=(defn.entity_key,) if defn is not None else (),
                entity_filters=(),
                bulk_view=None,
                is_system=False,
                connection_id=conn.id,
                connection_entity_id=ent.id,
                workflow_id_prefix=sync_workflow_id_prefix_for(conn.id, ent.id),
                schedule_id=schedule_id,
            )
        )
    targets.sort(key=lambda item: item.display_name.lower())
    return tuple(targets)


def resolve_entity_sync_scopes(
    *,
    entity_keys: Sequence[str],
    entities: Sequence[ConnectionEntityConfig],
    entity_definitions: Sequence[EntityDefinition],
) -> tuple[tuple[str, str], ...]:
    """Return ``(workflow_id_prefix, schedule_id)`` for all connection entities matching keys."""
    if not entity_keys or not entities or not entity_definitions:
        return ()
    key_set = {k.strip() for k in entity_keys if k and k.strip()}
    canonical_types = {
        defn.canonical_type.strip().upper()
        for defn in entity_definitions
        if defn.entity_key in key_set
    }
    if not canonical_types:
        return ()
    scopes: list[tuple[str, str]] = []
    seen_prefixes: set[str] = set()
    for ent in entities:
        if ent.canonical_entity_type.strip().upper() not in canonical_types:
            continue
        prefix = sync_workflow_id_prefix_for(ent.connection_id, ent.id)
        if prefix in seen_prefixes:
            continue
        seen_prefixes.add(prefix)
        sched_id = ent.temporal_schedule_id or schedule_id_for(ent.connection_id, ent.id)
        scopes.append((prefix, sched_id))
    return tuple(scopes)


def build_unified_run_match_filters(
    defn: WorkflowCatalogEntryDto,
    *,
    default_sync_workflow_name: str | None,
    entities: Sequence[ConnectionEntityConfig],
    entity_definitions: Sequence[EntityDefinition],
) -> tuple[tuple[str, str | None], ...]:
    """Build ``(workflow_type, workflow_id_prefix)`` match pairs for a unified catalog workflow."""
    filters: list[tuple[str, str | None]] = [(defn.workflow_type, None)]
    seen: set[tuple[str, str | None]] = {(defn.workflow_type, None)}
    for extra_type in defn.run_workflow_types:
        clean = extra_type.strip()
        if clean and (clean, None) not in seen:
            seen.add((clean, None))
            filters.append((clean, None))
    if defn.include_entity_sync_runs:
        key_set = {k.strip() for k in defn.entity_keys if k and k.strip()}
        for ent_defn in entity_definitions:
            if ent_defn.entity_key in key_set:
                canonical_slug = ent_defn.canonical_type.strip().lower()
                if canonical_slug:
                    push_pair = (
                        WORKFLOW_ENTITY_INITIAL_PUSH,
                        entity_initial_push_workflow_id_prefix(canonical_slug),
                    )
                    if push_pair not in seen:
                        seen.add(push_pair)
                        filters.append(push_pair)
        if default_sync_workflow_name:
            for prefix, _sched_id in resolve_entity_sync_scopes(
                entity_keys=defn.entity_keys,
                entities=entities,
                entity_definitions=entity_definitions,
            ):
                pair = (default_sync_workflow_name, prefix)
                if pair not in seen:
                    seen.add(pair)
                    filters.append(pair)
    return tuple(filters)


def pick_newest_execution(
    candidates: Sequence[WorkflowExecutionSummary],
) -> WorkflowExecutionSummary | None:
    """Select the most recent workflow execution deterministically across multiple run sources."""
    if not candidates:
        return None
    epoch = datetime.min.replace(tzinfo=UTC)
    return max(
        candidates,
        key=lambda item: (item.start_time_utc or epoch, item.workflow_id),
    )


__all__ = [
    "CatalogTarget",
    "build_connection_sync_targets",
    "build_unified_run_match_filters",
    "pick_newest_execution",
    "resolve_entity_sync_scopes",
    "sync_mode_to_trigger_kind",
]
