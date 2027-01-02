"""Pure Layer-1 builders for operator-friendly Inbound -> Process -> Outbound run summaries."""

from __future__ import annotations

from collections.abc import Sequence

from audit import RawEventAudit
from connections import SyncRun, SyncRunStatus
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import (
    PipelineStageId,
    PipelineStageOutcomeKind,
    WorkflowPipelineContext,
    WorkflowRunPipelineSummaryDto,
    WorkflowStageSummaryDto,
    build_sync_run_pipeline_summary,
)
from temporal import WorkflowExecutionStatus, WorkflowPipelineStages


def format_sync_run_records_summary(run: SyncRun) -> str:
    """Return a concise Runs-table summary for one ConnectionEntitySync SyncRun."""
    if run.status in (SyncRunStatus.QUEUED, SyncRunStatus.RUNNING):
        return (
            f"{run.records_synced:,} synced (in progress)" if run.records_synced else "In progress"
        )
    if run.status is SyncRunStatus.FAILED:
        return f"Failed ({run.records_failed:,} errors)" if run.records_failed else "Failed"
    if run.records_fetched == 0 and run.records_synced == 0 and run.records_failed == 0:
        return "No new data"
    if run.records_failed > 0:
        return f"{run.records_synced:,} synced · {run.records_failed:,} failed"
    return f"{run.records_synced:,} synced"


def _resolve_outbound_stage(
    deliveries: Sequence[DeliveryLedgerEntry],
    *,
    wf_status: WorkflowExecutionStatus,
) -> WorkflowStageSummaryDto:
    count = len(deliveries)
    if count == 0:
        if wf_status is WorkflowExecutionStatus.RUNNING:
            return WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=PipelineStageOutcomeKind.RUNNING,
                headline="Pending delivery",
                record_count=0,
            )
        return WorkflowStageSummaryDto(
            stage_id=PipelineStageId.OUTBOUND.value,
            label="Outbound",
            outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
            headline="No outbound delivery needed",
            detail="No downstream payload was required for this run.",
            record_count=0,
        )
    if any(d.status is DeliveryStatus.FAILED for d in deliveries):
        failed_cnt = sum(1 for d in deliveries if d.status is DeliveryStatus.FAILED)
        return WorkflowStageSummaryDto(
            stage_id=PipelineStageId.OUTBOUND.value,
            label="Outbound",
            outcome=PipelineStageOutcomeKind.FAILED,
            headline=f"{failed_cnt:,} delivery failed",
            detail="Inspect delivery details below or trigger Replay.",
            record_count=count,
        )
    if any(d.status in (DeliveryStatus.RETRYING, DeliveryStatus.IN_FLIGHT) for d in deliveries):
        return WorkflowStageSummaryDto(
            stage_id=PipelineStageId.OUTBOUND.value,
            label="Outbound",
            outcome=PipelineStageOutcomeKind.RUNNING,
            headline=f"{count:,} delivering",
            record_count=count,
        )
    first = deliveries[0]
    http_note = f" (HTTP {first.http_status_code})" if first.http_status_code is not None else ""
    return WorkflowStageSummaryDto(
        stage_id=PipelineStageId.OUTBOUND.value,
        label="Outbound",
        outcome=PipelineStageOutcomeKind.DELIVERED,
        headline=f"{first.target_system} · {count:,} delivered{http_note}",
        record_count=count,
    )


def resolve_workflow_pipeline_summary(
    *,
    stages_shape: WorkflowPipelineStages,
    wf_status: WorkflowExecutionStatus,
    ctx: WorkflowPipelineContext | None,
) -> WorkflowRunPipelineSummaryDto:
    """Return enricher-provided summary or build a guaranteed honest Layer-1 fallback summary."""
    if ctx is not None and ctx.pipeline_summary is not None:
        return ctx.pipeline_summary

    raw_event: RawEventAudit | None = ctx.raw_event if ctx is not None else None
    deliveries = ctx.deliveries if ctx is not None else ()
    quarantined = len(ctx.quarantined_events) if ctx is not None else 0
    processed = (ctx.batch_records_total or len(ctx.batch_records)) if ctx is not None else 0
    delivered = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    fetched = max(processed, 1 if raw_event is not None else 0)

    is_failed = wf_status in {
        WorkflowExecutionStatus.FAILED,
        WorkflowExecutionStatus.TERMINATED,
        WorkflowExecutionStatus.TIMED_OUT,
        WorkflowExecutionStatus.CANCELED,
    }
    is_running = wf_status is WorkflowExecutionStatus.RUNNING
    stages: list[WorkflowStageSummaryDto] = []
    if stages_shape in (
        WorkflowPipelineStages.INBOUND_PROCESS,
        WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
    ):
        if raw_event is not None:
            stages.append(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                    headline=f"{raw_event.source_system} · received",
                    detail=f"Inbound payload recorded ({raw_event.status.value}).",
                    record_count=fetched,
                )
            )
        else:
            stages.append(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=(
                        PipelineStageOutcomeKind.RUNNING
                        if is_running
                        else PipelineStageOutcomeKind.NO_NEW_DATA
                    ),
                    headline="In progress" if is_running else "No inbound payload",
                    detail=(
                        "Waiting for inbound input."
                        if is_running
                        else "No external inbound payload was recorded for this run."
                    ),
                    record_count=0,
                )
            )

    if is_failed:
        proc_outcome = PipelineStageOutcomeKind.FAILED
        proc_headline = f"{wf_status.value.title()}"
    elif is_running:
        proc_outcome = PipelineStageOutcomeKind.RUNNING
        proc_headline = "Running"
    elif quarantined > 0:
        proc_outcome = PipelineStageOutcomeKind.PARTIAL
        proc_headline = f"{processed:,} processed · {quarantined:,} quarantined"
    elif processed > 0:
        proc_outcome = PipelineStageOutcomeKind.DATA_PROCESSED
        proc_headline = f"{processed:,} processed"
    else:
        proc_outcome = PipelineStageOutcomeKind.NO_NEW_DATA
        proc_headline = "Completed · 0 records"

    stages.append(
        WorkflowStageSummaryDto(
            stage_id=PipelineStageId.WORKFLOW.value,
            label="Process",
            outcome=proc_outcome,
            headline=proc_headline,
            record_count=processed,
        )
    )
    if stages_shape in (
        WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        WorkflowPipelineStages.PROCESS_OUTBOUND,
    ):
        stages.append(_resolve_outbound_stage(deliveries, wf_status=wf_status))
    if is_failed:
        headline = f"Workflow ended with status {wf_status.value}."
    elif is_running:
        headline = "Workflow is currently running."
    elif processed == 0 and delivered == 0 and raw_event is None:
        headline = "Completed with no new data to process or deliver."
    elif delivered > 0:
        headline = f"Processed {processed:,} record(s) and completed {delivered:,} delivery(ies)."
    else:
        headline = f"Processed {processed:,} record(s) cleanly."
    return WorkflowRunPipelineSummaryDto(
        stages_shape=stages_shape,
        headline=headline,
        records_fetched=fetched,
        records_processed=processed,
        records_quarantined=quarantined,
        records_delivered=delivered,
        stages=tuple(stages),
    )


def format_pipeline_records_summary(summary: WorkflowRunPipelineSummaryDto) -> str | None:
    """Format a compact Runs-column label from a WorkflowRunPipelineSummaryDto."""
    if summary.records_quarantined > 0:
        return f"{summary.records_processed:,} ok · {summary.records_quarantined:,} quarantined"
    if summary.records_delivered == 0 and any(
        s.outcome is PipelineStageOutcomeKind.UNCHANGED_SKIPPED for s in summary.stages
    ):
        return "Up to date"
    if summary.records_processed > 0 and summary.records_delivered > 0:
        return f"{summary.records_processed:,} · {summary.records_delivered:,} delivered"
    if summary.records_processed > 0:
        return f"{summary.records_processed:,} processed"
    if summary.records_delivered > 0:
        return f"{summary.records_delivered:,} delivered"
    if any(s.outcome is PipelineStageOutcomeKind.NO_NEW_DATA for s in summary.stages):
        return "No new data"
    return None


__all__ = [
    "build_sync_run_pipeline_summary",
    "format_pipeline_records_summary",
    "format_sync_run_records_summary",
    "resolve_workflow_pipeline_summary",
]
