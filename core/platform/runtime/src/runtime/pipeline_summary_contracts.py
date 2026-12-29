"""Domain-agnostic stage outcome, stage IDs, and run pipeline summary DTOs for Layer-1."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from connections import SyncRun, SyncRunStatus
from temporal.contracts import WorkflowPipelineStages


class PipelineStageId(StrEnum):
    """Canonical stage identifiers shared by backend summaries and Cockpit stepper."""

    INBOUND = "inbound"
    WORKFLOW = "workflow"
    OUTBOUND = "outbound"


class PipelineStageOutcomeKind(StrEnum):
    """Plain-English stage outcome discriminator for workflow run pipeline summaries."""

    DATA_PROCESSED = "DATA_PROCESSED"
    NO_NEW_DATA = "NO_NEW_DATA"
    UNCHANGED_SKIPPED = "UNCHANGED_SKIPPED"
    DELIVERED = "DELIVERED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"
    RUNNING = "RUNNING"
    NOT_APPLICABLE = "NOT_APPLICABLE"


@dataclass(frozen=True)
class WorkflowStageSummaryDto:
    """Operator-friendly status and explanation for one pipeline stage (Inbound/Process/Outbound)."""

    stage_id: str
    label: str
    outcome: PipelineStageOutcomeKind
    headline: str
    detail: str | None = None
    record_count: int = 0


@dataclass(frozen=True)
class WorkflowRunPipelineSummaryDto:
    """Adaptive Inbound -> Process -> Outbound summary attached to a workflow run detail."""

    stages_shape: WorkflowPipelineStages = WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND
    headline: str = ""
    records_fetched: int = 0
    records_processed: int = 0
    records_quarantined: int = 0
    records_delivered: int = 0
    stages: tuple[WorkflowStageSummaryDto, ...] = ()


def build_sync_run_pipeline_summary(run: SyncRun) -> WorkflowRunPipelineSummaryDto:
    """Build an honest 2-stage (Inbound -> Process) summary from durable SyncRun counts."""
    fetched, synced, failed = run.records_fetched, run.records_synced, run.records_failed

    if run.status in (SyncRunStatus.QUEUED, SyncRunStatus.RUNNING):
        return WorkflowRunPipelineSummaryDto(
            stages_shape=WorkflowPipelineStages.INBOUND_PROCESS,
            headline=f"Syncing records from source ({synced:,} processed so far).",
            records_fetched=fetched,
            records_processed=synced,
            records_quarantined=failed,
            records_delivered=0,
            stages=(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=PipelineStageOutcomeKind.RUNNING,
                    headline=f"Fetching ({fetched:,} fetched)" if fetched else "Polling source",
                    record_count=fetched,
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.WORKFLOW.value,
                    label="Process",
                    outcome=PipelineStageOutcomeKind.RUNNING,
                    headline=f"Normalizing ({synced:,} saved)",
                    record_count=synced,
                ),
            ),
        )

    if run.status is SyncRunStatus.FAILED:
        err_detail = run.error_detail or "Sync failed before completion."
        return WorkflowRunPipelineSummaryDto(
            stages_shape=WorkflowPipelineStages.INBOUND_PROCESS,
            headline=f"Sync failed: {err_detail}",
            records_fetched=fetched,
            records_processed=synced,
            records_quarantined=failed,
            records_delivered=0,
            stages=(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=(
                        PipelineStageOutcomeKind.DATA_PROCESSED
                        if fetched > 0
                        else PipelineStageOutcomeKind.FAILED
                    ),
                    headline=f"{fetched:,} fetched" if fetched > 0 else "Fetch failed",
                    detail=err_detail if fetched == 0 else None,
                    record_count=fetched,
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.WORKFLOW.value,
                    label="Process",
                    outcome=PipelineStageOutcomeKind.FAILED,
                    headline="Processing failed",
                    detail=err_detail,
                    record_count=synced,
                ),
            ),
        )

    if fetched == 0 and synced == 0 and failed == 0:
        return WorkflowRunPipelineSummaryDto(
            stages_shape=WorkflowPipelineStages.INBOUND_PROCESS,
            headline="No new data fetched — source returned 0 changes since the previous sync.",
            records_fetched=0,
            records_processed=0,
            records_quarantined=0,
            records_delivered=0,
            stages=(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
                    headline="No new data fetched",
                    detail="Polled source successfully — 0 new or updated records since the last sync.",
                    record_count=0,
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.WORKFLOW.value,
                    label="Process",
                    outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
                    headline="Up to date · 0 processed",
                    detail="Canonical catalog is already up to date with the source.",
                    record_count=0,
                ),
            ),
        )

    proc_outcome = (
        PipelineStageOutcomeKind.PARTIAL if failed > 0 else PipelineStageOutcomeKind.DATA_PROCESSED
    )
    proc_headline = (
        f"{synced:,} normalized · {failed:,} quarantined"
        if failed > 0
        else f"{synced:,} normalized"
    )
    return WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS,
        headline=(
            f"Fetched {fetched:,} records, normalized {synced:,}, and quarantined {failed:,}."
            if failed > 0
            else f"Fetched and normalized {synced:,} records cleanly."
        ),
        records_fetched=fetched,
        records_processed=synced,
        records_quarantined=failed,
        records_delivered=0,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.INBOUND.value,
                label="Inbound",
                outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                headline=f"{fetched:,} fetched",
                detail=f"Pulled {fetched:,} records from source connection.",
                record_count=fetched,
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=proc_outcome,
                headline=proc_headline,
                detail="Validated, mapped, and persisted to canonical catalog.",
                record_count=synced,
            ),
        ),
    )


__all__ = [
    "PipelineStageId",
    "PipelineStageOutcomeKind",
    "WorkflowPipelineStages",
    "WorkflowRunPipelineSummaryDto",
    "WorkflowStageSummaryDto",
    "build_sync_run_pipeline_summary",
]
