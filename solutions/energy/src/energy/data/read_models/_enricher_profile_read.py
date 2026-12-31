"""Energy workflow pipeline enricher for all 8 On-Demand HES Profile Read workflows."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from delivery_ledger import DeliveryStatus, SqlAlchemyDeliveryLedgerRepository
from energy.data.tables import ProfileReadBatchRecord, ProfileReadCommandRecord
from energy.domain.models import EnergyEntity, ProfileReadBatchStatus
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


async def enrich_profile_read_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    """Resolve ProfileReadBatch, per-device commands, Bronze/raw event, and Kafka deliveries."""
    stmt = select(ProfileReadBatchRecord).where(
        ProfileReadBatchRecord.temporal_workflow_id == workflow_id
    )
    batch = (await session.execute(stmt)).scalar_one_or_none()
    if batch is None:
        return None

    cmd_stmt = (
        select(ProfileReadCommandRecord)
        .where(ProfileReadCommandRecord.batch_id == batch.id)
        .order_by(ProfileReadCommandRecord.id)
        .limit(MAX_WORKFLOW_BATCH_RECORDS)
    )
    commands = tuple((await session.execute(cmd_stmt)).scalars().all())

    raw_repo = SqlAlchemyRawEventAuditRepository(session)
    raw_event = (
        await raw_repo.get_by_id(batch.raw_event_id)
        if batch.raw_event_id
        else (await raw_repo.get_by_trace_id(batch.trace_id) if batch.trace_id else None)
    )

    delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
    query_keys = [workflow_id, batch.id, batch.request_id]
    if batch.trace_id:
        query_keys.append(batch.trace_id)
    deliveries = tuple(await delivery_repo.find_matching_queries(tuple(query_keys), limit=50))
    dlv_status_by_id = {d.id: d.status.value for d in deliveries}

    total_captures = sum(int(c.records_published) for c in commands)
    bronze_count = sum(1 for c in commands if c.bronze_uri)
    records = tuple(
        WorkflowPipelineBatchRecord(
            entity_key=EnergyEntity.METER_ASSET.explorer_key,
            record_id=c.device_id,
            display_key=c.device_id,
            secondary_key=c.hes_vendor or batch.command_to,
            summary=(
                f"{batch.profile_name} ({batch.command_to}) · {c.records_published} capture(s)"
                if c.records_published > 0
                else (c.error_message or f"{batch.profile_name} · {c.status}")
            ),
            status=c.status,
            delivery_status=(
                dlv_status_by_id.get(
                    c.delivery_ledger_id, WorkflowRecordDeliveryStatus.UNKNOWN.value
                )
                if c.delivery_ledger_id
                else WorkflowRecordDeliveryStatus.PENDING.value
            ),
        )
        for c in commands
    )

    failed_total = int(batch.failed_count) + int(batch.expired_count)
    succeeded_total = int(batch.succeeded_count) + int(batch.partial_count)
    delivered_count = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)

    if batch.status == ProfileReadBatchStatus.AWAITING_HES_DATA.value:
        proc_outcome = PipelineStageOutcomeKind.RUNNING
        proc_headline = f"Awaiting async HES callbacks ({batch.total_devices:,} device(s))"
    elif batch.status in (
        ProfileReadBatchStatus.RECEIVED.value,
        ProfileReadBatchStatus.PROCESSING.value,
    ):
        proc_outcome = PipelineStageOutcomeKind.RUNNING
        proc_headline = f"Reading {batch.total_devices:,} device(s)"
    elif failed_total > 0 and succeeded_total == 0:
        proc_outcome = PipelineStageOutcomeKind.FAILED
        proc_headline = f"{failed_total:,} device(s) failed"
    elif failed_total > 0 or int(batch.partial_count) > 0:
        proc_outcome = PipelineStageOutcomeKind.PARTIAL
        proc_headline = f"{succeeded_total:,} ok · {failed_total:,} failed"
    elif succeeded_total == 0 and int(batch.no_data_count) > 0:
        proc_outcome = PipelineStageOutcomeKind.NO_NEW_DATA
        proc_headline = "HES returned no data"
    else:
        proc_outcome = PipelineStageOutcomeKind.DATA_PROCESSED
        proc_headline = (
            f"{succeeded_total:,} device(s) · {total_captures:,} capture(s)"
            if total_captures > 0
            else f"{succeeded_total:,} device(s) completed"
        )

    inbound_detail = (
        f"MDM request '{batch.request_id}' ({batch.profile_name} → {batch.command_to}) "
        f"for {batch.total_devices:,} device(s); {bronze_count:,} HES Bronze response(s) archived."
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
    out_headline = (
        f"Published {delivered_count:,} message(s) to Kafka"
        if delivered_count > 0
        else "No Kafka delivery recorded"
    )
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        headline=(
            f"Read {batch.profile_name} ({batch.command_to}) for {batch.total_devices:,} device(s): "
            f"{total_captures:,} OBIS capture(s) published."
            if succeeded_total > 0
            else f"Profile read {batch.request_id} ended with status {batch.status}."
        ),
        records_fetched=int(batch.total_devices),
        records_processed=len(commands),
        records_quarantined=failed_total,
        records_delivered=delivered_count,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.INBOUND.value,
                label="Inbound",
                outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                headline=f"{batch.source_system} · {batch.total_devices:,} device(s)",
                detail=inbound_detail,
                record_count=int(batch.total_devices),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=proc_outcome,
                headline=proc_headline,
                detail=f"OBIS {batch.profile_obis} normalized and archived to Bronze ({bronze_count:,}).",
                record_count=len(commands),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=out_outcome,
                headline=out_headline,
                record_count=delivered_count,
            ),
        ),
    )

    effective_trace = (
        batch.trace_id
        or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
        or next((d.trace_id for d in deliveries if d.trace_id), None)
    )
    return WorkflowPipelineContext(
        trace_id=effective_trace,
        correlation_id=batch.request_id or fallback_corr_id,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=records,
        batch_records_total=int(batch.total_devices),
        pipeline_summary=summary,
    )


__all__ = ["enrich_profile_read_workflow"]
