"""Unified workflow catalog projection combining solution workflows and active connection syncs."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from api.application.workflows.presentation import format_entity_label
from api.application.workflows.queries import collect_schedules_bounded
from api.ports import WorkflowOperationsPort
from connections import (
    CONNECTION_SYNC_TAG,
    ConnectionEntityConfig,
    ConnectionSpec,
    SyncMode,
    schedule_id_for,
    sync_workflow_id_prefix_for,
)
from http_api import strip_tenant_workflow_prefix
from runtime import EntityDefinition
from seedwork import DomainError, Result
from temporal import (
    WorkflowBulkViewKind,
    WorkflowCatalogEntryDto,
    WorkflowEntityFilterDto,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowScheduleSummary,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

_CATALOG_CONCURRENCY_LIMIT = 8


@dataclass(frozen=True)
class WorkflowCatalogItemDto:
    """Workflow catalog entry enriched with latest run status, data scope, and schedule summary."""

    workflow_type: str
    display_name: str
    tags: tuple[str, ...]
    trigger_kind: WorkflowTriggerKind
    task_queue: str
    description: str
    entity_keys: tuple[str, ...] = ()
    entity_filters: tuple[WorkflowEntityFilterDto, ...] = ()
    bulk_view: WorkflowBulkViewKind | None = None
    is_system: bool = False
    connection_id: str | None = None
    connection_entity_id: str | None = None
    workflow_id_prefix: str | None = None
    schedule_id: str | None = None
    active_schedule_count: int = 0
    next_scheduled_run_utc: datetime | None = None
    latest_run_id: str | None = None
    latest_run_status: WorkflowExecutionStatus | None = None
    latest_run_started_at_utc: datetime | None = None


@dataclass(frozen=True)
class _CatalogTarget:
    workflow_type: str
    display_name: str
    tags: tuple[str, ...]
    trigger_kind: WorkflowTriggerKind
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


def _sync_mode_to_trigger_kind(mode: SyncMode) -> WorkflowTriggerKind:
    if mode is SyncMode.SCHEDULED:
        return WorkflowTriggerKind.SCHEDULED
    if mode is SyncMode.WEBHOOK:
        return WorkflowTriggerKind.WEBHOOK
    return WorkflowTriggerKind.MANUAL


def _build_connection_sync_targets(
    *,
    sync_workflow_type: str | None,
    base_task_queue: str,
    connections: Sequence[ConnectionSpec],
    entities: Sequence[ConnectionEntityConfig],
    entity_definitions: Sequence[EntityDefinition],
) -> tuple[_CatalogTarget, ...]:
    if not sync_workflow_type or not connections or not entities:
        return ()
    conn_by_id = {conn.id: conn for conn in connections}
    defn_by_canonical = {defn.canonical_type.strip().upper(): defn for defn in entity_definitions}
    targets: list[_CatalogTarget] = []
    for ent in entities:
        if not ent.is_enabled:
            continue
        conn = conn_by_id.get(ent.connection_id)
        if conn is None:
            continue
        defn = defn_by_canonical.get(ent.canonical_entity_type.strip().upper())
        entity_label = format_entity_label(ent.source_entity_name)
        target_label = defn.label if defn is not None else entity_label
        schedule_id = ent.temporal_schedule_id or schedule_id_for(conn.id, ent.id)
        targets.append(
            _CatalogTarget(
                workflow_type=sync_workflow_type,
                display_name=f"{conn.name} → {entity_label}",
                tags=(CONNECTION_SYNC_TAG,),
                trigger_kind=_sync_mode_to_trigger_kind(ent.sync_mode),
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


class ListWorkflowCatalogUseCase:
    """Return all solution workflows, active connection syncs, and system workflows enriched live."""

    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        catalog: Sequence[WorkflowCatalogEntryDto] = (),
        default_connection_sync_workflow_name: str | None = None,
        connections: Sequence[ConnectionSpec] = (),
        entities: Sequence[ConnectionEntityConfig] = (),
        entity_definitions: Sequence[EntityDefinition] = (),
    ) -> None:
        self._workflow_ops = workflow_ops
        self._catalog: tuple[WorkflowCatalogEntryDto, ...] = tuple(catalog)
        self._default_sync_workflow_name = default_connection_sync_workflow_name
        self._connections: tuple[ConnectionSpec, ...] = tuple(connections)
        self._entities: tuple[ConnectionEntityConfig, ...] = tuple(entities)
        self._entity_definitions: tuple[EntityDefinition, ...] = tuple(entity_definitions)

    def _build_targets(self) -> tuple[_CatalogTarget, ...]:
        static_targets = tuple(
            _CatalogTarget(
                workflow_type=defn.workflow_type,
                display_name=defn.display_name,
                tags=defn.tags,
                trigger_kind=defn.trigger_kind,
                task_queue=defn.task_queue,
                description=defn.description,
                entity_keys=defn.entity_keys,
                entity_filters=defn.entity_filters,
                bulk_view=defn.bulk_view,
                is_system=defn.is_system,
            )
            for defn in self._catalog
        )
        sync_entry = next(
            (d for d in self._catalog if d.workflow_type == self._default_sync_workflow_name),
            None,
        )
        sync_targets = _build_connection_sync_targets(
            sync_workflow_type=self._default_sync_workflow_name,
            base_task_queue=(
                sync_entry.task_queue if sync_entry is not None else WorkflowTaskQueue.DEFAULT.value
            ),
            connections=self._connections,
            entities=self._entities,
            entity_definitions=self._entity_definitions,
        )
        return static_targets + sync_targets

    async def execute(self) -> Result[tuple[WorkflowCatalogItemDto, ...], DomainError]:
        targets = self._build_targets()
        if not targets:
            return Result.ok(())
        semaphore = asyncio.Semaphore(_CATALOG_CONCURRENCY_LIMIT)

        async def _latest_for(target: _CatalogTarget) -> Result[WorkflowExecutionPage, DomainError]:
            async with semaphore:
                return await self._workflow_ops.list_workflows(
                    workflow_type=target.workflow_type,
                    workflow_id_prefix=target.workflow_id_prefix,
                    page_size=1,
                )

        schedules_res, per_target_results = await asyncio.gather(
            collect_schedules_bounded(self._workflow_ops),
            asyncio.gather(*(_latest_for(target) for target in targets)),
        )
        if schedules_res.is_err:
            return Result.fail(schedules_res.unwrap_err())

        schedules_by_type: dict[str, list[WorkflowScheduleSummary]] = {}
        schedules_by_id: dict[str, WorkflowScheduleSummary] = {}
        for sched in schedules_res.unwrap():
            if not sched.paused:
                schedules_by_type.setdefault(sched.workflow_type, []).append(sched)
                schedules_by_id[sched.schedule_id] = sched
                stripped_id = strip_tenant_workflow_prefix(sched.schedule_id)
                schedules_by_id.setdefault(stripped_id, sched)

        entries: list[WorkflowCatalogItemDto] = []
        for target, res in zip(targets, per_target_results, strict=True):
            if res.is_err:
                return Result.fail(res.unwrap_err())
            page = res.unwrap()
            latest = page.items[0] if page.items else None
            if target.schedule_id is not None:
                matched = schedules_by_id.get(target.schedule_id) or schedules_by_id.get(
                    strip_tenant_workflow_prefix(target.schedule_id)
                )
                active_scheds = [matched] if matched is not None else []
            else:
                active_scheds = schedules_by_type.get(target.workflow_type, [])
            next_times = [s.next_action_utc for s in active_scheds if s.next_action_utc is not None]
            entries.append(
                WorkflowCatalogItemDto(
                    workflow_type=target.workflow_type,
                    display_name=target.display_name,
                    tags=target.tags,
                    trigger_kind=target.trigger_kind,
                    task_queue=target.task_queue,
                    description=target.description,
                    entity_keys=target.entity_keys,
                    entity_filters=target.entity_filters,
                    bulk_view=target.bulk_view,
                    is_system=target.is_system,
                    connection_id=target.connection_id,
                    connection_entity_id=target.connection_entity_id,
                    workflow_id_prefix=target.workflow_id_prefix,
                    schedule_id=target.schedule_id,
                    active_schedule_count=len(active_scheds),
                    next_scheduled_run_utc=min(next_times) if next_times else None,
                    latest_run_id=latest.workflow_id if latest is not None else None,
                    latest_run_status=latest.status if latest is not None else None,
                    latest_run_started_at_utc=(
                        latest.start_time_utc if latest is not None else None
                    ),
                )
            )
        return Result.ok(tuple(entries))


__all__ = [
    "ListWorkflowCatalogUseCase",
    "WorkflowCatalogItemDto",
]
