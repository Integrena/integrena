"""Unified workflow catalog projection combining solution workflows and active connection syncs."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from api.application.workflows._entity_sync_runs import (
    CatalogTarget,
    build_connection_sync_targets,
    build_unified_run_match_filters,
    pick_newest_execution,
    resolve_entity_sync_scopes,
)
from api.application.workflows.queries import collect_schedules_bounded
from api.ports import WorkflowOperationsPort
from connections import ConnectionEntityConfig, ConnectionSpec
from correlation import WorkflowLinkRepositoryPort
from http_api import strip_tenant_workflow_prefix
from runtime import EntityDefinition
from seedwork import DomainError, Result, TransientError
from temporal import (
    WorkflowBulkViewKind,
    WorkflowCatalogEntryDto,
    WorkflowEntityFilterDto,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)
from temporal.index import (
    WORKFLOW_INDEX_UNAVAILABLE_CODE,
    CatalogLatestLookupSpec,
    WorkflowIndexReadPort,
)

_CATALOG_CONCURRENCY_LIMIT = 8


@dataclass(frozen=True)
class WorkflowCatalogItemDto:
    """Workflow catalog entry enriched with latest run status, data scope, and schedule summary."""

    workflow_type: str
    display_name: str
    tags: tuple[str, ...]
    trigger_kinds: tuple[WorkflowTriggerKind, ...]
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
    flow_group_key: str | None = None
    flow_group_label: str | None = None
    parent_workflow_type: str | None = None
    step_order: int = 0
    waiting_links_count: int = 0


class ListWorkflowCatalogUseCase:
    """Return all solution workflows, active connection syncs, and system workflows.

    When ``workflow_index`` (PostgreSQL CQRS index) is wired, resolves all latest runs and active
    schedules in O(1) indexed SQL queries with ZERO Temporal Visibility RPCs.
    """

    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort | None = None,
        workflow_index: WorkflowIndexReadPort | None = None,
        workflow_link_repo: WorkflowLinkRepositoryPort | None = None,
        catalog: Sequence[WorkflowCatalogEntryDto] = (),
        default_connection_sync_workflow_name: str | None = None,
        connections: Sequence[ConnectionSpec] = (),
        entities: Sequence[ConnectionEntityConfig] = (),
        entity_definitions: Sequence[EntityDefinition] = (),
    ) -> None:
        self._workflow_ops = workflow_ops
        self._workflow_index = workflow_index
        self._workflow_link_repo = workflow_link_repo
        self._catalog: tuple[WorkflowCatalogEntryDto, ...] = tuple(catalog)
        self._default_sync_workflow_name = default_connection_sync_workflow_name
        self._connections: tuple[ConnectionSpec, ...] = tuple(connections)
        self._entities: tuple[ConnectionEntityConfig, ...] = tuple(entities)
        self._entity_definitions: tuple[EntityDefinition, ...] = tuple(entity_definitions)

    def _build_targets(self) -> tuple[CatalogTarget, ...]:
        static_targets: list[CatalogTarget] = []
        for defn in self._catalog:
            has_unified_runs = bool(defn.run_workflow_types) or defn.include_entity_sync_runs
            run_lookups = (
                build_unified_run_match_filters(
                    defn,
                    default_sync_workflow_name=self._default_sync_workflow_name,
                    entities=self._entities,
                    entity_definitions=self._entity_definitions,
                )
                if has_unified_runs
                else ()
            )
            extra_sched_ids = (
                tuple(
                    sched_id
                    for _prefix, sched_id in resolve_entity_sync_scopes(
                        entity_keys=defn.entity_keys,
                        entities=self._entities,
                        entity_definitions=self._entity_definitions,
                    )
                )
                if defn.include_entity_sync_runs
                else ()
            )
            static_targets.append(
                CatalogTarget(
                    workflow_type=defn.workflow_type,
                    display_name=defn.display_name,
                    tags=defn.tags,
                    trigger_kinds=defn.resolved_trigger_kinds,
                    task_queue=defn.task_queue,
                    description=defn.description,
                    entity_keys=defn.entity_keys,
                    entity_filters=defn.entity_filters,
                    bulk_view=defn.bulk_view,
                    is_system=defn.is_system,
                    flow_group_key=defn.flow_group_key,
                    flow_group_label=defn.flow_group_label,
                    parent_workflow_type=defn.parent_workflow_type,
                    step_order=defn.step_order,
                    run_lookups=run_lookups,
                    extra_schedule_ids=extra_sched_ids,
                )
            )
        owned_entity_keys = frozenset(
            key
            for defn in self._catalog
            if defn.include_entity_sync_runs
            for key in defn.entity_keys
        )
        sync_entry = next(
            (d for d in self._catalog if d.workflow_type == self._default_sync_workflow_name),
            None,
        )
        sync_targets = build_connection_sync_targets(
            sync_workflow_type=self._default_sync_workflow_name,
            base_task_queue=(
                sync_entry.task_queue if sync_entry is not None else WorkflowTaskQueue.DEFAULT.value
            ),
            connections=self._connections,
            entities=self._entities,
            entity_definitions=self._entity_definitions,
            owned_entity_keys=owned_entity_keys,
        )
        return tuple(static_targets) + sync_targets

    async def _load_from_index(
        self,
        targets: tuple[CatalogTarget, ...],
        index_repo: WorkflowIndexReadPort,
    ) -> Result[
        tuple[tuple[WorkflowScheduleSummary, ...], dict[str, WorkflowExecutionSummary]],
        DomainError,
    ]:
        specs: list[CatalogLatestLookupSpec] = []
        target_keys: dict[int, list[str]] = {}
        for idx, target in enumerate(targets):
            lookups = target.run_lookups or ((target.workflow_type, target.workflow_id_prefix),)
            keys: list[str] = []
            for sub_idx, (wf_type, wf_prefix) in enumerate(lookups):
                key = f"{idx}:{sub_idx}"
                keys.append(key)
                specs.append(
                    CatalogLatestLookupSpec(
                        key=key,
                        workflow_type=wf_type,
                        workflow_id_prefix=wf_prefix,
                    )
                )
            target_keys[idx] = keys
        snap_res = await index_repo.get_catalog_snapshot(specs)
        if snap_res.is_err:
            return snap_res
        schedules, raw_latest = snap_res.unwrap()
        merged: dict[str, WorkflowExecutionSummary] = {}
        for idx, keys in target_keys.items():
            best = pick_newest_execution([raw_latest[k] for k in keys if k in raw_latest])
            if best is not None:
                merged[str(idx)] = best
        return Result.ok((schedules, merged))

    async def _load_from_temporal_fallback(
        self,
        targets: tuple[CatalogTarget, ...],
        workflow_ops: WorkflowOperationsPort,
    ) -> Result[
        tuple[tuple[WorkflowScheduleSummary, ...], dict[str, WorkflowExecutionSummary]],
        DomainError,
    ]:
        semaphore = asyncio.Semaphore(_CATALOG_CONCURRENCY_LIMIT)

        async def _latest_for(
            target: CatalogTarget,
        ) -> Result[WorkflowExecutionSummary | None, DomainError]:
            lookups = target.run_lookups or ((target.workflow_type, target.workflow_id_prefix),)
            candidates: list[WorkflowExecutionSummary] = []
            async with semaphore:
                for wf_type, wf_prefix in lookups:
                    res = await workflow_ops.list_workflows(
                        workflow_type=wf_type,
                        workflow_id_prefix=wf_prefix,
                        page_size=1,
                    )
                    if res.is_err:
                        return Result.fail(res.unwrap_err())
                    page = res.unwrap()
                    if page.items:
                        candidates.append(page.items[0])
            return Result.ok(pick_newest_execution(candidates))

        schedules_res, per_target_results = await asyncio.gather(
            collect_schedules_bounded(workflow_ops),
            asyncio.gather(*(_latest_for(target) for target in targets)),
        )
        if schedules_res.is_err:
            return Result.fail(schedules_res.unwrap_err())
        latest_map: dict[str, WorkflowExecutionSummary] = {}
        for idx, res in enumerate(per_target_results):
            if res.is_err:
                return Result.fail(res.unwrap_err())
            summary = res.unwrap()
            if summary is not None:
                latest_map[str(idx)] = summary
        return Result.ok((tuple(schedules_res.unwrap()), latest_map))

    async def execute(self) -> Result[tuple[WorkflowCatalogItemDto, ...], DomainError]:
        targets = self._build_targets()
        if not targets:
            return Result.ok(())
        if self._workflow_index is not None:
            loaded_res = await self._load_from_index(targets, self._workflow_index)
        elif self._workflow_ops is not None:
            loaded_res = await self._load_from_temporal_fallback(targets, self._workflow_ops)
        else:
            return Result.fail(
                TransientError(
                    code=WORKFLOW_INDEX_UNAVAILABLE_CODE,
                    message="Neither workflow index nor Temporal operations port is wired.",
                    remediation_hint="Configure PostgreSQL workflow index or Temporal client.",
                )
            )
        if loaded_res.is_err:
            return Result.fail(loaded_res.unwrap_err())
        schedules, latest_by_idx = loaded_res.unwrap()
        waiting_counts: dict[str, int] = {}
        if self._workflow_link_repo is not None:
            waiting_res = await self._workflow_link_repo.count_waiting_by_parent_workflow_type()
            if waiting_res.is_err:
                return Result.fail(waiting_res.unwrap_err())
            waiting_counts = dict(waiting_res.unwrap())

        schedules_by_type: dict[str, list[WorkflowScheduleSummary]] = {}
        schedules_by_id: dict[str, WorkflowScheduleSummary] = {}
        for sched in schedules:
            if not sched.paused:
                schedules_by_type.setdefault(sched.workflow_type, []).append(sched)
                schedules_by_id[sched.schedule_id] = sched
                stripped_id = strip_tenant_workflow_prefix(sched.schedule_id)
                schedules_by_id.setdefault(stripped_id, sched)

        entries: list[WorkflowCatalogItemDto] = []
        for idx, target in enumerate(targets):
            latest = latest_by_idx.get(str(idx))
            if target.schedule_id is not None:
                matched = schedules_by_id.get(target.schedule_id) or schedules_by_id.get(
                    strip_tenant_workflow_prefix(target.schedule_id)
                )
                active_scheds = [matched] if matched is not None else []
            else:
                active_scheds = list(schedules_by_type.get(target.workflow_type, ()))
                seen_sched_ids = {s.schedule_id for s in active_scheds}
                for extra_sid in target.extra_schedule_ids:
                    matched = schedules_by_id.get(extra_sid) or schedules_by_id.get(
                        strip_tenant_workflow_prefix(extra_sid)
                    )
                    if matched is not None and matched.schedule_id not in seen_sched_ids:
                        seen_sched_ids.add(matched.schedule_id)
                        active_scheds.append(matched)
            next_times = [s.next_action_utc for s in active_scheds if s.next_action_utc is not None]
            entries.append(
                WorkflowCatalogItemDto(
                    workflow_type=target.workflow_type,
                    display_name=target.display_name,
                    tags=target.tags,
                    trigger_kinds=target.trigger_kinds,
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
                    flow_group_key=target.flow_group_key,
                    flow_group_label=target.flow_group_label,
                    parent_workflow_type=target.parent_workflow_type,
                    step_order=target.step_order,
                    waiting_links_count=waiting_counts.get(target.workflow_type, 0),
                )
            )
        return Result.ok(tuple(entries))


__all__ = [
    "ListWorkflowCatalogUseCase",
    "WorkflowCatalogItemDto",
]
