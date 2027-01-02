"""Trace-Primary and STREAM_DIRECT WorkflowExecutionDetail builders from durable PostgreSQL evidence."""

from __future__ import annotations

from typing import Final

from connections import (
    ConnectionsIdPrefix,
    ExecutionEngine,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
)
from delivery_ledger import DeliveryStatus
from http_api import WorkflowPipelineContext
from seedwork import TRACE_ID_PREFIX
from temporal import WorkflowExecutionDetail, WorkflowExecutionStatus, WorkflowExecutionSummary
from temporal.index import WorkflowIndexReadPort

TRACE_PRIMARY_WORKFLOW_TYPE: Final[str] = "WorkflowExecution"
STREAM_DIRECT_WORKFLOW_TYPE: Final[str] = "StreamDirectWebhookSync"
ARCHIVED_TASK_QUEUE: Final[str] = "archived"
STREAM_DIRECT_TASK_QUEUE: Final[str] = "stream-direct"

_SYNC_RUN_STATUS_TO_WF_STATUS: dict[SyncRunStatus, WorkflowExecutionStatus] = {
    SyncRunStatus.QUEUED: WorkflowExecutionStatus.RUNNING,
    SyncRunStatus.RUNNING: WorkflowExecutionStatus.RUNNING,
    SyncRunStatus.COMPLETED: WorkflowExecutionStatus.COMPLETED,
    SyncRunStatus.PARTIAL: WorkflowExecutionStatus.PARTIAL,
    SyncRunStatus.FAILED: WorkflowExecutionStatus.FAILED,
    SyncRunStatus.CANCELED: WorkflowExecutionStatus.CANCELED,
}


def has_durable_trace_context(ctx: WorkflowPipelineContext | None) -> bool:
    """Return True when the permanent Trace/Pipeline ledger owns evidence for this workflow."""
    if ctx is None:
        return False
    return bool(ctx.raw_event is not None or ctx.deliveries or ctx.batch_records or ctx.traces)


def is_direct_run_identifier(workflow_id: str) -> bool:
    """Return True when the identifier targets a Postgres-native SyncRun or Trace (zero Temporal)."""
    clean = workflow_id.strip()
    return clean.startswith(ConnectionsIdPrefix.SYNC_RUN) or clean.startswith(TRACE_ID_PREFIX)


def build_trace_primary_detail(
    *,
    workflow_id: str,
    ctx: WorkflowPipelineContext,
) -> WorkflowExecutionDetail:
    """Build WorkflowExecutionDetail from the permanent Trace/Pipeline ledger when Temporal history is archived."""
    has_failed_delivery = any(d.status is DeliveryStatus.FAILED for d in ctx.deliveries)
    status = (
        WorkflowExecutionStatus.FAILED if has_failed_delivery else WorkflowExecutionStatus.COMPLETED
    )
    timestamps = [
        *([ctx.raw_event.received_at_utc] if ctx.raw_event is not None else []),
        *(d.created_at_utc for d in ctx.deliveries),
    ]
    close_timestamps = [
        *(
            [ctx.raw_event.processed_at_utc]
            if ctx.raw_event is not None and ctx.raw_event.processed_at_utc is not None
            else []
        ),
        *(d.delivered_at_utc for d in ctx.deliveries if d.delivered_at_utc is not None),
        *(d.updated_at_utc for d in ctx.deliveries),
    ]
    start_utc = min(timestamps) if timestamps else None
    close_utc = max(close_timestamps) if close_timestamps else start_utc
    duration_ms = (
        max(0, int((close_utc - start_utc).total_seconds() * 1000))
        if start_utc is not None and close_utc is not None
        else None
    )
    summary = WorkflowExecutionSummary(
        workflow_id=workflow_id,
        run_id=ctx.trace_id or workflow_id,
        workflow_type=TRACE_PRIMARY_WORKFLOW_TYPE,
        status=status,
        task_queue=ARCHIVED_TASK_QUEUE,
        start_time_utc=start_utc,
        close_time_utc=close_utc,
        execution_duration_ms=duration_ms,
        history_length=0,
    )
    return WorkflowExecutionDetail(
        summary=summary,
        steps=(),
        history_truncated=True,
        total_history_length=0,
    )


def build_stream_direct_run_detail(*, run: SyncRun) -> WorkflowExecutionDetail:
    """Build WorkflowExecutionDetail for a Kafka STREAM_DIRECT SyncRun with zero Temporal RPCs."""
    wf_status = _SYNC_RUN_STATUS_TO_WF_STATUS.get(run.status, WorkflowExecutionStatus.COMPLETED)
    close_utc = run.completed_at_utc
    duration_ms = (
        max(0, int((close_utc - run.started_at_utc).total_seconds() * 1000))
        if close_utc is not None
        else None
    )
    wf_type = (
        STREAM_DIRECT_WORKFLOW_TYPE
        if run.execution_engine is ExecutionEngine.STREAM_DIRECT
        else TRACE_PRIMARY_WORKFLOW_TYPE
    )
    queue = (
        STREAM_DIRECT_TASK_QUEUE
        if run.execution_engine is ExecutionEngine.STREAM_DIRECT
        else ARCHIVED_TASK_QUEUE
    )
    summary = WorkflowExecutionSummary(
        workflow_id=run.id,
        run_id=run.trace_id or run.id,
        workflow_type=wf_type,
        status=wf_status,
        task_queue=queue,
        start_time_utc=run.started_at_utc,
        close_time_utc=close_utc,
        execution_duration_ms=duration_ms,
        history_length=0,
    )
    return WorkflowExecutionDetail(
        summary=summary,
        steps=(),
        history_truncated=False,
        total_history_length=0,
    )


async def resolve_direct_run_detail(
    *,
    workflow_id: str,
    sync_run_repo: SyncRunRepositoryPort | None,
    pipeline_ctx: WorkflowPipelineContext | None,
    workflow_index: WorkflowIndexReadPort | None = None,
) -> WorkflowExecutionDetail | None:
    """Resolve a STREAM_DIRECT SyncRun or Trace-native run purely from PostgreSQL (zero Temporal)."""
    clean = workflow_id.strip()
    if clean.startswith(ConnectionsIdPrefix.SYNC_RUN) and sync_run_repo is not None:
        run = await sync_run_repo.get_run_by_id(clean)
        if run is not None:
            return build_stream_direct_run_detail(run=run)
    if workflow_index is not None:
        idx_res = await workflow_index.get_execution_by_id(clean)
        if idx_res.is_ok:
            idx_summary = idx_res.unwrap()
            if idx_summary is not None:
                return WorkflowExecutionDetail(
                    summary=idx_summary,
                    steps=(),
                    history_truncated=False,
                    total_history_length=0,
                )
    if pipeline_ctx is not None and has_durable_trace_context(pipeline_ctx):
        return build_trace_primary_detail(workflow_id=clean, ctx=pipeline_ctx)
    return None


__all__ = [
    "ARCHIVED_TASK_QUEUE",
    "STREAM_DIRECT_TASK_QUEUE",
    "STREAM_DIRECT_WORKFLOW_TYPE",
    "TRACE_PRIMARY_WORKFLOW_TYPE",
    "build_stream_direct_run_detail",
    "build_trace_primary_detail",
    "has_durable_trace_context",
    "is_direct_run_identifier",
    "resolve_direct_run_detail",
]
