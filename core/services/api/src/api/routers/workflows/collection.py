"""Workflow catalog and workflow execution list endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from api.application.workflows import (
    ListWorkflowCatalogUseCase,
    ListWorkflowsQuery,
    ListWorkflowsUseCase,
    format_sync_run_records_summary,
    workflow_types_for_tag,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.workflows._shared import (
    WorkflowCatalogItemResponse,
    WorkflowCatalogListResponse,
    WorkflowListResponse,
    WorkflowSummaryResponse,
    build_presentation_resolver,
    needs_sync_lookup_for_workflows,
    require_workflow_ops,
    sync_workflow_types,
)
from api.runtime import get_api_runtime
from authz import PlatformCapability
from connections import ConnectionEntityConfig, ConnectionSpec, SyncRun, SyncRunQueryPort
from http_api import RequireCapability, raise_http_for_domain_error, strip_tenant_workflow_prefix
from temporal import WorkflowEntityFilterDto, WorkflowExecutionStatus

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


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
                trigger_kind=item.trigger_kind.value,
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
    workflow_ops = require_workflow_ops(runtime)
    use_case = ListWorkflowsUseCase(workflow_ops=workflow_ops)

    normalized_tag = tag.strip().lower() if tag and tag.strip() else None
    tag_types = (
        workflow_types_for_tag(normalized_tag, catalog=bundle.workflow_catalog)
        if normalized_tag is not None and workflow_type is None
        else None
    )
    if tag_types is not None and not tag_types:
        return WorkflowListResponse(items=[], next_page_token=None)
    res = await use_case.execute(
        ListWorkflowsQuery(
            status=status,
            workflow_type=workflow_type,
            workflow_types=tag_types,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            page_size=page_size,
            next_page_token=next_page_token,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    raw_items = page.items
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
        next_page_token=page.next_page_token,
    )
