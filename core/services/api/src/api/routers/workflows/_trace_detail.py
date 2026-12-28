"""Trace-Primary WorkflowExecutionDetail builder from durable PostgreSQL pipeline evidence."""

from __future__ import annotations

from typing import Final

from delivery_ledger import DeliveryStatus
from http_api import WorkflowPipelineContext
from temporal import WorkflowExecutionDetail, WorkflowExecutionStatus, WorkflowExecutionSummary

TRACE_PRIMARY_WORKFLOW_TYPE: Final[str] = "WorkflowExecution"
ARCHIVED_TASK_QUEUE: Final[str] = "archived"


def has_durable_trace_context(ctx: WorkflowPipelineContext | None) -> bool:
    """Return True when the permanent Trace/Pipeline ledger owns evidence for this workflow."""
    if ctx is None:
        return False
    return bool(ctx.raw_event is not None or ctx.deliveries or ctx.batch_records or ctx.traces)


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


__all__ = [
    "ARCHIVED_TASK_QUEUE",
    "TRACE_PRIMARY_WORKFLOW_TYPE",
    "build_trace_primary_detail",
    "has_durable_trace_context",
]
