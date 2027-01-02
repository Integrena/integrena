"""Unit tests for Layer-1 workflow run pipeline summary builders and formatters."""

from __future__ import annotations

from datetime import UTC, datetime

from api.application.workflows.pipeline_summary import (
    build_sync_run_pipeline_summary,
    format_pipeline_records_summary,
    format_sync_run_records_summary,
    resolve_workflow_pipeline_summary,
)
from connections import SyncRun, SyncRunStatus, SyncStrategy, SyncTriggerType
from http_api import (
    PipelineStageOutcomeKind,
    WorkflowPipelineContext,
    WorkflowRunPipelineSummaryDto,
    WorkflowStageSummaryDto,
)
from temporal import WorkflowExecutionStatus, WorkflowPipelineStages


def _make_sync_run(
    *,
    status: SyncRunStatus = SyncRunStatus.COMPLETED,
    records_fetched: int = 0,
    records_synced: int = 0,
    records_failed: int = 0,
    error_detail: str | None = None,
) -> SyncRun:
    now = datetime(2026, 12, 29, 10, 0, tzinfo=UTC)
    return SyncRun(
        id="ig_run_test_001",
        connection_entity_id="ig_ent_test_001",
        trigger_type=SyncTriggerType.SCHEDULED,
        sync_strategy=SyncStrategy.INCREMENTAL,
        status=status,
        temporal_workflow_id="sync:ig_con_1:ig_ent_1",
        correlation_id="corr-sync-001",
        records_fetched=records_fetched,
        records_synced=records_synced,
        records_failed=records_failed,
        started_at_utc=now,
        completed_at_utc=now if status is SyncRunStatus.COMPLETED else None,
        error_detail=error_detail,
    )


def test_build_sync_run_pipeline_summary_no_new_data_is_two_stage_healthy() -> None:
    run = _make_sync_run(
        status=SyncRunStatus.COMPLETED,
        records_fetched=0,
        records_synced=0,
        records_failed=0,
    )
    summary = build_sync_run_pipeline_summary(run)

    assert summary.stages_shape is WorkflowPipelineStages.INBOUND_PROCESS
    assert "No new data fetched" in summary.headline
    assert [st.stage_id for st in summary.stages] == ["inbound", "workflow"]
    assert summary.stages[0].outcome is PipelineStageOutcomeKind.NO_NEW_DATA
    assert summary.stages[0].headline == "No new data fetched"
    assert summary.stages[1].label == "Process"
    assert summary.stages[1].outcome is PipelineStageOutcomeKind.NO_NEW_DATA
    assert format_sync_run_records_summary(run) == "No new data"


def test_build_sync_run_pipeline_summary_processed_records_cleanly() -> None:
    run = _make_sync_run(
        status=SyncRunStatus.COMPLETED,
        records_fetched=100,
        records_synced=100,
        records_failed=0,
    )
    summary = build_sync_run_pipeline_summary(run)

    assert summary.stages_shape is WorkflowPipelineStages.INBOUND_PROCESS
    assert summary.records_fetched == 100
    assert summary.records_processed == 100
    assert summary.records_quarantined == 0
    assert summary.stages[0].outcome is PipelineStageOutcomeKind.DATA_PROCESSED
    assert summary.stages[1].outcome is PipelineStageOutcomeKind.DATA_PROCESSED
    assert format_sync_run_records_summary(run) == "100 synced"


def test_build_sync_run_pipeline_summary_partial_quarantined_records() -> None:
    run = _make_sync_run(
        status=SyncRunStatus.PARTIAL,
        records_fetched=100,
        records_synced=95,
        records_failed=5,
    )
    summary = build_sync_run_pipeline_summary(run)

    assert summary.stages[1].outcome is PipelineStageOutcomeKind.PARTIAL
    assert "5 quarantined" in summary.stages[1].headline
    assert format_sync_run_records_summary(run) == "95 synced · 5 failed"


def test_build_sync_run_pipeline_summary_failed_run_exposes_error_detail() -> None:
    run = _make_sync_run(
        status=SyncRunStatus.FAILED,
        records_fetched=0,
        records_synced=0,
        records_failed=1,
        error_detail="SAP IS-U returned HTTP 503",
    )
    summary = build_sync_run_pipeline_summary(run)

    assert "SAP IS-U returned HTTP 503" in summary.headline
    assert summary.stages[0].outcome is PipelineStageOutcomeKind.FAILED
    assert summary.stages[1].outcome is PipelineStageOutcomeKind.FAILED
    assert format_sync_run_records_summary(run) == "Failed (1 errors)"


def test_build_sync_run_pipeline_summary_queued_status_reports_running() -> None:
    run = _make_sync_run(status=SyncRunStatus.QUEUED, records_fetched=0, records_synced=0)
    summary = build_sync_run_pipeline_summary(run)

    assert summary.stages[0].outcome is PipelineStageOutcomeKind.RUNNING
    assert summary.stages[1].outcome is PipelineStageOutcomeKind.RUNNING
    assert format_sync_run_records_summary(run) == "In progress"


def test_resolve_workflow_pipeline_summary_respects_enricher_summary() -> None:
    explicit = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.PROCESS_OUTBOUND,
        headline="No overdue outages found during scheduled sweep.",
        records_fetched=0,
        records_processed=0,
        records_quarantined=0,
        records_delivered=0,
        stages=(
            WorkflowStageSummaryDto(
                stage_id="workflow",
                label="Process",
                outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
                headline="No overdue outages found",
                record_count=0,
            ),
            WorkflowStageSummaryDto(
                stage_id="outbound",
                label="Outbound",
                outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
                headline="No OMS escalation needed",
                record_count=0,
            ),
        ),
    )
    resolved = resolve_workflow_pipeline_summary(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        wf_status=WorkflowExecutionStatus.COMPLETED,
        ctx=WorkflowPipelineContext(pipeline_summary=explicit),
    )
    assert resolved is explicit


def test_resolve_workflow_pipeline_summary_fallback_process_outbound_omits_inbound() -> None:
    resolved = resolve_workflow_pipeline_summary(
        stages_shape=WorkflowPipelineStages.PROCESS_OUTBOUND,
        wf_status=WorkflowExecutionStatus.COMPLETED,
        ctx=None,
    )
    assert [st.stage_id for st in resolved.stages] == ["workflow", "outbound"]
    assert resolved.stages[0].label == "Process"
    assert resolved.stages[0].outcome is PipelineStageOutcomeKind.NO_NEW_DATA
    assert resolved.stages[1].outcome is PipelineStageOutcomeKind.NO_NEW_DATA


def test_format_pipeline_records_summary_covers_unchanged_skipped_outcome() -> None:
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        headline="Work Order is already up to date.",
        records_fetched=0,
        records_processed=0,
        records_quarantined=0,
        records_delivered=0,
        stages=(
            WorkflowStageSummaryDto(
                stage_id="workflow",
                label="Process",
                outcome=PipelineStageOutcomeKind.UNCHANGED_SKIPPED,
                headline="Already up to date",
                record_count=0,
            ),
        ),
    )
    assert format_pipeline_records_summary(summary) == "Up to date"
