"""Workflow catalog and workflow execution list endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from api.application.workflows import (
    ListWorkflowCatalogUseCase,
    ListWorkflowsQuery,
    ListWorkflowsUseCase,
    format_sync_run_records_summary,
    workflow_types_for_tag,
)
from api.application.workflows._entity_sync_runs import build_unified_run_match_filters
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.workflows._shared import (
    WorkflowListResponse,
    WorkflowSummaryResponse,
    build_presentation_resolver,
    needs_sync_lookup_for_workflows,
    require_workflow_ops,
    sync_workflow_types,
)
from api.routers.workflows._trace_detail import STREAM_DIRECT_TASK_QUEUE
from api.runtime import get_api_runtime
from authz import PlatformCapability
from connections import ConnectionEntityConfig, ConnectionSpec, SyncRun, SyncRunQueryPort
from http_api import RequireCapability, raise_http_for_domain_error, strip_tenant_workflow_prefix
from temporal import WorkflowEntityFilterDto, WorkflowExecutionStatus

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


class WorkflowCatalogItemResponse(BaseModel):
    workflow_type: str
    display_name: str
    tags: list[str] = Field(default_factory=list)
    trigger_kinds: list[str] = Field(default_factory=list)
    task_queue: str
    description: str
    entity_keys: list[str] = Field(default_factory=list)
    entity_filters: dict[str, dict[str, str]] = Field(default_factory=dict)
    bulk_view: str | None = None
    is_system: bool = False
    connection_id: str | None = None
    connection_entity_id: str | None = None
    workflow_id_prefix: str | None = None
    schedule_id: str | None = None
    active_schedule_count: int = 0
    next_scheduled_run_utc: datetime | None = None
    latest_run_id: str | None = None
    latest_run_status: str | None = None
    latest_run_started_at_utc: datetime | None = None
    flow_group_key: str | None = None
    flow_group_label: str | None = None
    parent_workflow_type: str | None = None
    step_order: int = 0
    waiting_links_count: int = 0


class WorkflowCatalogListResponse(BaseModel):
    items: list[WorkflowCatalogItemResponse]


def _serialize_entity_filters(
    filters: tuple[WorkflowEntityFilterDto, ...],
) -> dict[str, dict[str, str]]:
    grouped: dict[str, dict[str, str]] = {}
    for entry in filters:
        grouped.setdefault(entry.entity_key, {})[entry.param] = entry.value
    return grouped


@router.get("/catalog", response_model=WorkflowCatalogListResponse)
async def list_workflow_catalog(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="workflows")),
    ],
) -> WorkflowCatalogListResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    connections: tuple[ConnectionSpec, ...] = ()
    entities: tuple[ConnectionEntityConfig, ...] = ()
    if runtime.connection_repo is not None:
        connections = tuple(await runtime.connection_repo.list_connections())
        entities = tuple(await runtime.connection_repo.list_all_entities())
    use_case = ListWorkflowCatalogUseCase(
        workflow_ops=(
            runtime.workflow_ops
            if runtime.workflow_index is not None
            else require_workflow_ops(runtime)
        ),
        workflow_index=runtime.workflow_index,
        workflow_link_repo=runtime.workflow_link_repo,
        catalog=bundle.workflow_catalog,
        default_connection_sync_workflow_name=bundle.default_connection_sync_workflow_name,
        connections=connections,
        entities=entities,
        entity_definitions=bundle.entities,
    )
    res = await use_case.execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return WorkflowCatalogListResponse(
        items=[
            WorkflowCatalogItemResponse(
                workflow_type=item.workflow_type,
                display_name=item.display_name,
                tags=list(item.tags),
                trigger_kinds=[t.value for t in item.trigger_kinds],
                task_queue=item.task_queue,
                description=item.description,
                entity_keys=list(item.entity_keys),
                entity_filters=_serialize_entity_filters(item.entity_filters),
                bulk_view=item.bulk_view.value if item.bulk_view is not None else None,
                is_system=item.is_system,
                connection_id=item.connection_id,
                connection_entity_id=item.connection_entity_id,
                workflow_id_prefix=item.workflow_id_prefix,
                schedule_id=item.schedule_id,
                active_schedule_count=item.active_schedule_count,
                next_scheduled_run_utc=item.next_scheduled_run_utc,
                latest_run_id=item.latest_run_id,
                latest_run_status=(
                    item.latest_run_status.value if item.latest_run_status is not None else None
                ),
                latest_run_started_at_utc=item.latest_run_started_at_utc,
                flow_group_key=item.flow_group_key,
                flow_group_label=item.flow_group_label,
                parent_workflow_type=item.parent_workflow_type,
                step_order=item.step_order,
                waiting_links_count=item.waiting_links_count,
            )
            for item in res.unwrap()
        ]
    )


@router.get("", response_model=WorkflowListResponse)
async def list_workflows(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="workflows")),
    ],
    status: WorkflowExecutionStatus | None = None,
    tag: str | None = Query(default=None, max_length=64),
    workflow_type: str | None = Query(default=None, max_length=128),
    task_queue: str | None = Query(default=None, max_length=128),
    workflow_id_prefix: str | None = Query(default=None, max_length=128),
    page_size: int = Query(default=25, ge=1, le=100),
    next_page_token: str | None = Query(default=None, max_length=4096),
) -> WorkflowListResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)

    normalized_tag = tag.strip().lower() if tag and tag.strip() else None
    tag_types = (
        workflow_types_for_tag(normalized_tag, catalog=bundle.workflow_catalog)
        if normalized_tag is not None and workflow_type is None
        else None
    )
    if tag_types is not None and not tag_types:
        return WorkflowListResponse(items=[], next_page_token=None)

    catalog_entry = (
        bundle.workflow_catalog_by_type.get(workflow_type.strip())
        if workflow_type and workflow_type.strip()
        else None
    )
    is_unified_runs_query = catalog_entry is not None and (
        bool(catalog_entry.run_workflow_types) or catalog_entry.include_entity_sync_runs
    )
    is_stream_direct_query = (
        task_queue is not None and task_queue.strip() == STREAM_DIRECT_TASK_QUEUE
    ) or (
        catalog_entry is not None
        and catalog_entry.task_queue == STREAM_DIRECT_TASK_QUEUE
        and not is_unified_runs_query
    )
    if is_unified_runs_query and runtime.workflow_index is not None and catalog_entry is not None:
        conn_entities: tuple[ConnectionEntityConfig, ...] = ()
        if catalog_entry.include_entity_sync_runs and runtime.connection_repo is not None:
            conn_entities = tuple(await runtime.connection_repo.list_all_entities())
        match_filters = build_unified_run_match_filters(
            catalog_entry,
            default_sync_workflow_name=bundle.default_connection_sync_workflow_name,
            entities=conn_entities,
            entity_definitions=bundle.entities,
        )
        offset = int(next_page_token) if next_page_token and next_page_token.isdigit() else 0
        idx_res = await runtime.workflow_index.list_executions(
            match_filters=match_filters,
            status=status,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            limit=page_size + 1,
            offset=offset,
        )
        if idx_res.is_err:
            raise_http_for_domain_error(idx_res.unwrap_err())
        idx_rows = idx_res.unwrap()
        has_more = len(idx_rows) > page_size
        raw_items = idx_rows[:page_size]
        page_next_token: str | None = str(offset + page_size) if has_more else None
    elif is_stream_direct_query and runtime.workflow_index is not None:
        offset = int(next_page_token) if next_page_token and next_page_token.isdigit() else 0
        idx_res = await runtime.workflow_index.list_executions(
            workflow_type=workflow_type,
            status=status,
            task_queue=task_queue or STREAM_DIRECT_TASK_QUEUE,
            workflow_id_prefix=workflow_id_prefix,
            limit=page_size + 1,
            offset=offset,
        )
        if idx_res.is_err:
            raise_http_for_domain_error(idx_res.unwrap_err())
        idx_rows = idx_res.unwrap()
        has_more = len(idx_rows) > page_size
        raw_items = idx_rows[:page_size]
        page_next_token = str(offset + page_size) if has_more else None
    else:
        workflow_ops = require_workflow_ops(runtime)
        use_case = ListWorkflowsUseCase(workflow_ops=workflow_ops)
        fallback_types = tag_types
        fallback_type = workflow_type
        fb_filters: tuple[tuple[str, str | None], ...] = ()
        if is_unified_runs_query and catalog_entry is not None:
            conn_entities_fb: tuple[ConnectionEntityConfig, ...] = ()
            if catalog_entry.include_entity_sync_runs and runtime.connection_repo is not None:
                conn_entities_fb = tuple(await runtime.connection_repo.list_all_entities())
            fb_filters = build_unified_run_match_filters(
                catalog_entry,
                default_sync_workflow_name=bundle.default_connection_sync_workflow_name,
                entities=conn_entities_fb,
                entity_definitions=bundle.entities,
            )
            fallback_types = tuple(dict.fromkeys(wf_t for wf_t, _ in fb_filters))
            fallback_type = None
        res = await use_case.execute(
            ListWorkflowsQuery(
                status=status,
                workflow_type=fallback_type,
                workflow_types=fallback_types,
                task_queue=task_queue,
                workflow_id_prefix=workflow_id_prefix,
                page_size=page_size,
                next_page_token=next_page_token,
            )
        )
        if res.is_err:
            raise_http_for_domain_error(res.unwrap_err())
        page = res.unwrap()
        raw_items = (
            tuple(
                r
                for r in page.items
                if any(
                    r.workflow_type == f_t and (f_p is None or r.workflow_id.startswith(f_p))
                    for f_t, f_p in fb_filters
                )
            )
            if fb_filters
            else page.items
        )
        page_next_token = page.next_page_token
    sync_types = sync_workflow_types(bundle)
    resolver = await build_presentation_resolver(
        runtime,
        needs_connection_lookup=needs_sync_lookup_for_workflows(
            raw_items,
            sync_workflow_types_set=sync_types,
        ),
    )

    sync_runs_by_wf: dict[str, SyncRun] = {}
    if isinstance(runtime.sync_run_repo, SyncRunQueryPort) and raw_items:
        lookup_ids: list[str] = []
        for item in raw_items:
            if item.workflow_type in sync_types:
                lookup_ids.append(item.workflow_id)
                stripped_id = strip_tenant_workflow_prefix(item.workflow_id)
                if stripped_id != item.workflow_id:
                    lookup_ids.append(stripped_id)
        if lookup_ids:
            sync_runs_by_wf = dict(
                await runtime.sync_run_repo.list_runs_by_workflow_ids(lookup_ids)
            )

    enriched: list[WorkflowSummaryResponse] = []
    for item in raw_items:
        pres = resolver.resolve_run(item)
        if normalized_tag is not None and not any(
            t.strip().lower() == normalized_tag for t in pres.tags
        ):
            continue
        matched_run = sync_runs_by_wf.get(item.workflow_id) or sync_runs_by_wf.get(
            strip_tenant_workflow_prefix(item.workflow_id)
        )
        enriched.append(
            WorkflowSummaryResponse(
                workflow_id=item.workflow_id,
                run_id=item.run_id,
                workflow_type=item.workflow_type,
                display_name=pres.display_name,
                tags=list(pres.tags),
                trigger_label=pres.trigger_label,
                target_summary=pres.target_summary,
                status=item.status.value,
                task_queue=item.task_queue,
                start_time_utc=item.start_time_utc,
                close_time_utc=item.close_time_utc,
                execution_duration_ms=item.execution_duration_ms,
                history_length=item.history_length,
                records_summary=(
                    format_sync_run_records_summary(matched_run)
                    if matched_run is not None
                    else None
                ),
            )
        )
    return WorkflowListResponse(
        items=enriched,
        next_page_token=page_next_token,
    )
