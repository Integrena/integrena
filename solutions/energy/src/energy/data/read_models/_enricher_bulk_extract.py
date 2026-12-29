"""Energy workflow pipeline enricher for Bulk Historical AMI Extract parent & child workflows."""

from __future__ import annotations

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from delivery_ledger import DeliveryStatus, SqlAlchemyDeliveryLedgerRepository
from energy.data.tables import ExtractionJobRecord, ExtractionSliceRecord
from energy.domain.models import EnergyEntity, ExtractionJobStatus, ExtractionSliceStatus
from runtime.read_model_contracts import (
    MAX_WORKFLOW_BATCH_RECORDS,
    PipelineStageId,
    PipelineStageOutcomeKind,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    WorkflowPipelineStages,
    WorkflowRecordDeliveryStatus,
    WorkflowRunPipelineSummaryDto,
    WorkflowStageSummaryDto,
)


def _extract_parent_correlation_from_child_wf(workflow_id: str) -> str | None:
    marker = ":hes:"
    if marker in workflow_id:
        prefix = workflow_id.split(marker, 1)[0].strip()
        return prefix or None
    return None


async def enrich_bulk_extract_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    """Resolve ExtractionJob, ExtractionSlices, and MDM deliveries for parent & child runs."""
    child_corr = _extract_parent_correlation_from_child_wf(workflow_id)
    predicates = [
        ExtractionJobRecord.temporal_workflow_id == workflow_id,
        ExtractionJobRecord.correlation_id == workflow_id,
    ]
    if fallback_corr_id and fallback_corr_id != workflow_id:
        predicates.append(ExtractionJobRecord.correlation_id == fallback_corr_id)
    if child_corr:
        predicates.append(ExtractionJobRecord.correlation_id == child_corr)

    job = (
        await session.execute(select(ExtractionJobRecord).where(or_(*predicates)).limit(1))
    ).scalar_one_or_none()
    if job is None:
        return None

    slices = tuple(
        (
            await session.execute(
                select(ExtractionSliceRecord)
                .where(ExtractionSliceRecord.job_id == job.id)
                .order_by(ExtractionSliceRecord.id)
                .limit(MAX_WORKFLOW_BATCH_RECORDS)
            )
        )
        .scalars()
        .all()
    )

    raw_repo = SqlAlchemyRawEventAuditRepository(session)
    raw_event = (
        await raw_repo.get_by_trace_id(job.trace_id)
        if job.trace_id
        else await raw_repo.get_by_correlation_id(job.correlation_id)
    )

    delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
    query_keys = [workflow_id, job.id, job.correlation_id]
    if job.trace_id:
        query_keys.append(job.trace_id)
    for slc in slices:
        if slc.batch_manifest_id:
            query_keys.append(slc.batch_manifest_id)
    deliveries = tuple(await delivery_repo.find_matching_queries(tuple(query_keys), limit=50))

    delivered_count = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    total_meters = sum(int(s.meter_count) for s in slices)
    records = tuple(
        WorkflowPipelineBatchRecord(
            entity_key=EnergyEntity.INTERVAL_READINGS.explorer_key,
            record_id=s.batch_manifest_id or s.id,
            display_key=f"{s.hes_vendor} · {s.hes_endpoint_key}",
            secondary_key=f"{s.meter_count:,} meter(s)",
            summary=(
                s.last_error_detail
                or f"Window {s.slice_start_utc.strftime('%Y-%m-%d %H:%M')} → "
                f"{s.slice_end_utc.strftime('%H:%M')} UTC"
            ),
            status=s.status,
            delivery_status=(
                DeliveryStatus.DELIVERED.value
                if s.status == ExtractionSliceStatus.DELIVERED.value
                else (
                    DeliveryStatus.FAILED.value
                    if s.status == ExtractionSliceStatus.FAILED.value
                    else WorkflowRecordDeliveryStatus.PENDING.value
                )
            ),
        )
        for s in slices
    )

    if job.status == ExtractionJobStatus.RUNNING.value:
        proc_outcome = PipelineStageOutcomeKind.RUNNING
        proc_headline = f"{job.completed_slices}/{job.total_slices} slices ready"
    elif job.status == ExtractionJobStatus.FAILED.value:
        proc_outcome = PipelineStageOutcomeKind.FAILED
        proc_headline = f"{job.failed_slices}/{job.total_slices} slices failed"
    elif job.status == ExtractionJobStatus.PARTIAL_SLA.value:
        proc_outcome = PipelineStageOutcomeKind.PARTIAL
        proc_headline = f"{job.completed_slices}/{job.total_slices} slices delivered"
    elif job.total_slices == 0:
        proc_outcome = PipelineStageOutcomeKind.NO_NEW_DATA
        proc_headline = "0 bound meters matched window"
    else:
        proc_outcome = PipelineStageOutcomeKind.DATA_PROCESSED
        proc_headline = (
            f"{job.completed_slices}/{job.total_slices} slice(s) · {total_meters:,} meter(s)"
        )

    out_outcome = (
        PipelineStageOutcomeKind.DELIVERED
        if delivered_count > 0
        else (
            PipelineStageOutcomeKind.FAILED
            if any(d.status is DeliveryStatus.FAILED for d in deliveries)
            else PipelineStageOutcomeKind.NO_NEW_DATA
        )
    )
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        headline=(
            f"Extracted {job.completed_slices:,}/{job.total_slices:,} HES slice(s) "
            f"({total_meters:,} meter(s)) for {job.requested_by_system}."
            if job.total_slices > 0
            else f"No bound meters matched the extraction window for {job.requested_by_system}."
        ),
        records_fetched=int(job.total_slices),
        records_processed=int(job.completed_slices),
        records_quarantined=int(job.failed_slices),
        records_delivered=delivered_count,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.INBOUND.value,
                label="Inbound",
                outcome=(
                    PipelineStageOutcomeKind.DATA_PROCESSED
                    if job.total_slices > 0
                    else PipelineStageOutcomeKind.NO_NEW_DATA
                ),
                headline=(
                    f"{job.requested_by_system} · {job.total_slices:,} slice(s)"
                    if job.total_slices > 0
                    else f"{job.requested_by_system} · 0 slices"
                ),
                detail=f"Extract request '{job.correlation_id}' ({job.delivery_mode}).",
                record_count=int(job.total_slices),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=proc_outcome,
                headline=proc_headline,
                detail=f"Normalized Silver slices across {len({s.hes_vendor for s in slices})} HES vendor(s).",
                record_count=len(slices),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=out_outcome,
                headline=(
                    f"{job.requested_by_system} · {delivered_count:,} delivered"
                    if delivered_count > 0
                    else "No MDM delivery recorded"
                ),
                record_count=delivered_count,
            ),
        ),
    )

    effective_trace = (
        job.trace_id
        or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
        or next((d.trace_id for d in deliveries if d.trace_id), None)
    )
    return WorkflowPipelineContext(
        trace_id=effective_trace,
        correlation_id=job.correlation_id,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=records,
        batch_records_total=int(job.total_slices),
        pipeline_summary=summary,
    )


__all__ = ["enrich_bulk_extract_workflow"]
