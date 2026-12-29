"""Shared Pydantic schemas and helper utilities for workflow API endpoints."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import NoReturn

import structlog
from fastapi import HTTPException, Request
from pydantic import BaseModel, Field, field_validator

from api.application.workflows import WorkflowPresentationResolver
from api.ports import (
    ApiRuntime,
    AuthenticatedOperator,
    PiiVisibilityMode,
    WorkflowOperationsPort,
    resolve_module_catalog,
)
from audit import OperatorAuditEntry, PlatformAuditAction
from connections import SYNC_SCHEDULE_ID_PREFIX, SYNC_WORKFLOW_ID_PREFIX
from http_api import (
    RecordLineageDeliveryResponse,
    RecordRawEventLineageResponse,
    WorkflowRunPipelineSummaryDto,
    raise_http_for_domain_error,
    resolve_resource_pii_visibility_mode,
    strip_tenant_workflow_prefix,
)
from runtime.catalog import ApiModuleCatalog
from seedwork import TransientError
from strace import TraceLineageItemDTO, TraceStatus
from temporal import (
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

logger = structlog.get_logger(__name__)

RESERVED_WORKFLOW_POST_SUFFIXES: tuple[str, ...] = ("/cancel", "/terminate")
RESERVED_SCHEDULE_POST_SUFFIXES: tuple[str, ...] = ("/pause", "/unpause", "/trigger")


def raise_method_not_allowed(message: str, *, allow: str = "POST") -> NoReturn:
    raise HTTPException(
        status_code=405,
        detail={
            "code": "METHOD_NOT_ALLOWED",
            "message": message,
            "remediation_hint": f"Retry this control action using HTTP {allow}.",
        },
        headers={"Allow": allow},
    )


def require_workflow_ops(runtime: ApiRuntime) -> WorkflowOperationsPort:
    if runtime.workflow_ops is None:
        logger.error("workflow_ops_runtime_not_configured")
        raise_http_for_domain_error(
            TransientError(
                code="TEMPORAL_UNAVAILABLE",
                message="Workflow inspection runtime is not configured.",
                remediation_hint="Verify Temporal client wiring on ApiRuntime.",
            )
        )
    return runtime.workflow_ops


class WorkflowSummaryResponse(BaseModel):
    workflow_id: str
    run_id: str
    workflow_type: str
    display_name: str
    tags: list[str] = Field(default_factory=list)
    trigger_label: str
    target_summary: str | None = None
    status: str
    task_queue: str
    start_time_utc: datetime | None
    close_time_utc: datetime | None
    execution_duration_ms: int | None
    history_length: int
    records_summary: str | None = None


class WorkflowListResponse(BaseModel):
    items: list[WorkflowSummaryResponse]
    next_page_token: str | None


class WorkflowCatalogItemResponse(BaseModel):
    workflow_type: str
    display_name: str
    tags: list[str] = Field(default_factory=list)
    trigger_kind: str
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


class WorkflowCatalogListResponse(BaseModel):
    items: list[WorkflowCatalogItemResponse]


class WorkflowTimelineStepResponse(BaseModel):
    event_id: int
    step_kind: str
    name: str
    status: str
    attempt: int
    timestamp_utc: datetime | None
    duration_ms: int | None
    error_message: str | None


class WorkflowBatchRecordResponse(BaseModel):
    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None


class WorkflowTraceLineageResponse(BaseModel):
    trace_id: str
    parent_trace_id: str | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None
    status: str
    primary_layer: str
    replay_count: int = 0
    created_at: str | None = None


def serialize_workflow_traces(
    traces: Sequence[TraceLineageItemDTO],
) -> list[WorkflowTraceLineageResponse]:
    return [
        WorkflowTraceLineageResponse(
            trace_id=t.trace_id,
            parent_trace_id=t.parent_trace_id,
            original_trace_id=t.original_trace_id,
            correlation_id=t.correlation_id,
            status=(t.status.value if isinstance(t.status, TraceStatus) else str(t.status)),
            primary_layer=t.primary_layer,
            replay_count=t.replay_count,
            created_at=(
                t.created_at.isoformat() if isinstance(t.created_at, datetime) else t.created_at
            ),
        )
        for t in traces
    ]


class WorkflowStageSummaryResponse(BaseModel):
    stage_id: str
    label: str
    outcome: str
    headline: str
    detail: str | None = None
    record_count: int = 0


class WorkflowRunPipelineSummaryResponse(BaseModel):
    stages_shape: str
    headline: str
    records_fetched: int = 0
    records_processed: int = 0
    records_quarantined: int = 0
    records_delivered: int = 0
    stages: list[WorkflowStageSummaryResponse] = Field(default_factory=list)


def serialize_pipeline_summary(
    summary: WorkflowRunPipelineSummaryDto,
) -> WorkflowRunPipelineSummaryResponse:
    return WorkflowRunPipelineSummaryResponse(
        stages_shape=summary.stages_shape.value,
        headline=summary.headline,
        records_fetched=summary.records_fetched,
        records_processed=summary.records_processed,
        records_quarantined=summary.records_quarantined,
        records_delivered=summary.records_delivered,
        stages=[
            WorkflowStageSummaryResponse(
                stage_id=s.stage_id,
                label=s.label,
                outcome=s.outcome.value,
                headline=s.headline,
                detail=s.detail,
                record_count=s.record_count,
            )
            for s in summary.stages
        ],
    )


class WorkflowDetailResponse(BaseModel):
    summary: WorkflowSummaryResponse
    steps: list[WorkflowTimelineStepResponse]
    history_truncated: bool
    total_history_length: int
    trace_id: str | None = None
    correlation_id: str | None = None
    raw_event: RecordRawEventLineageResponse | None = None
    quarantined_events: list[RecordRawEventLineageResponse] = Field(default_factory=list)
    deliveries: list[RecordLineageDeliveryResponse] = Field(default_factory=list)
    batch_records: list[WorkflowBatchRecordResponse] = Field(default_factory=list)
    batch_records_total: int = 0
    traces: list[WorkflowTraceLineageResponse] = Field(default_factory=list)
    pipeline_summary: WorkflowRunPipelineSummaryResponse | None = None


class ScheduleSummaryResponse(BaseModel):
    schedule_id: str
    workflow_type: str
    display_name: str
    tags: list[str] = Field(default_factory=list)
    target_summary: str | None = None
    paused: bool
    notes: str | None
    cadence_label: str
    next_action_utc: datetime | None
    recent_action_count: int


class ScheduleListResponse(BaseModel):
    items: list[ScheduleSummaryResponse]
    next_page_token: str | None


class WorkflowReasonRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)
    run_id: str | None = Field(default=None, max_length=128)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class WorkflowActionResponse(BaseModel):
    status: str
    resource_id: str
    audit_log_id: str


async def build_presentation_resolver(
    runtime: ApiRuntime,
    *,
    needs_connection_lookup: bool = True,
) -> WorkflowPresentationResolver:
    bundle = resolve_module_catalog(runtime)
    plugin_presenter = runtime.module_extensions.workflow_presentation_resolver
    if not needs_connection_lookup or runtime.connection_repo is None:
        return WorkflowPresentationResolver(
            workflow_catalog=bundle.workflow_catalog,
            presentation_resolver=plugin_presenter,
        )
    connections = await runtime.connection_repo.list_connections()
    entities = await runtime.connection_repo.list_all_entities()
    return WorkflowPresentationResolver(
        connections=connections,
        entities=entities,
        workflow_catalog=bundle.workflow_catalog,
        presentation_resolver=plugin_presenter,
    )


def sync_workflow_types(bundle: ApiModuleCatalog) -> frozenset[str]:
    if bundle.default_connection_sync_workflow_name:
        return frozenset({bundle.default_connection_sync_workflow_name})
    return frozenset()


def needs_sync_lookup_for_workflows(
    items: tuple[WorkflowExecutionSummary, ...],
    *,
    sync_workflow_types_set: frozenset[str] = frozenset(),
) -> bool:
    return any(
        strip_tenant_workflow_prefix(item.workflow_id).startswith(SYNC_WORKFLOW_ID_PREFIX)
        or item.workflow_type in sync_workflow_types_set
        for item in items
    )


def needs_sync_lookup_for_schedules(
    items: tuple[WorkflowScheduleSummary, ...],
    *,
    sync_workflow_types_set: frozenset[str] = frozenset(),
) -> bool:
    return any(
        strip_tenant_workflow_prefix(item.schedule_id).startswith(SYNC_SCHEDULE_ID_PREFIX)
        or item.workflow_type in sync_workflow_types_set
        for item in items
    )


async def resolve_workflow_pipeline_visibility(
    request: Request,
    *,
    runtime: ApiRuntime,
    bundle: ApiModuleCatalog,
    operator: AuthenticatedOperator,
    summary: WorkflowExecutionSummary,
) -> PiiVisibilityMode:
    """Fail closed by default unless non-PII allowlisted or audited PII_RECORD_VIEW."""
    if summary.workflow_type in bundle.non_pii_workflow_types:
        return PiiVisibilityMode.UNMASKED
    if runtime.platform_ops_store is None:
        return PiiVisibilityMode.MASKED
    pii_mode = await resolve_resource_pii_visibility_mode(
        request,
        operator=operator,
        resource_type=f"workflow:{summary.workflow_type}",
        resource_id=summary.workflow_id,
    )
    if pii_mode is not PiiVisibilityMode.UNMASKED:
        return PiiVisibilityMode.MASKED
    audit_res = await runtime.platform_ops_store.append_audit_log(
        OperatorAuditEntry.create(
            actor_subject=operator.subject,
            action=PlatformAuditAction.PII_RECORD_VIEW.value,
            resource_type=f"workflow:{summary.workflow_type}",
            resource_id=summary.workflow_id,
            reason="Viewed unmasked pipeline payload on workflow detail",
            metadata=operator.audit_context_metadata(),
        )
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    return PiiVisibilityMode.UNMASKED
