"""Energy workflow pipeline enricher for outbound ERP/FSM entity sync workflows."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from delivery_ledger import DeliveryStatus, SqlAlchemyDeliveryLedgerRepository
from energy.domain.catalog import EnergyWorkflowType
from energy.domain.models import EnergyEntity
from runtime.read_model_contracts import (
    PipelineStageId,
    PipelineStageOutcomeKind,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    WorkflowPipelineStages,
    WorkflowRunPipelineSummaryDto,
    WorkflowStageSummaryDto,
)

_ENTITY_KEY_BY_SYNC_WORKFLOW: dict[str, tuple[str, str]] = {
    EnergyWorkflowType.METER_ASSET_SYNC.value: (
        EnergyEntity.METER_ASSET.explorer_key,
        "Meter Asset",
    ),
    EnergyWorkflowType.SERVICE_ORDER_SYNC.value: (
        EnergyEntity.SERVICE_ORDER.explorer_key,
        "Service Order",
    ),
    EnergyWorkflowType.WORK_ORDER_SYNC.value: (EnergyEntity.WORK_ORDER.explorer_key, "Work Order"),
}


async def enrich_outbound_entity_sync_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    workflow_type: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    """Resolve outbound ERP/FSM sync deliveries or honest 'Already up to date' unchanged outcome."""
    entity_key, entity_label = _ENTITY_KEY_BY_SYNC_WORKFLOW.get(
        workflow_type, (EnergyEntity.METER_ASSET.explorer_key, "Entity")
    )
    delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
    raw_repo = SqlAlchemyRawEventAuditRepository(session)

    query_keys = [workflow_id]
    if fallback_corr_id and fallback_corr_id != workflow_id:
        query_keys.append(fallback_corr_id)
    deliveries = tuple(await delivery_repo.find_matching_queries(tuple(query_keys), limit=20))
    raw_event = await raw_repo.get_by_correlation_id(fallback_corr_id or workflow_id)

    delivered_cnt = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    failed_cnt = sum(1 for d in deliveries if d.status is DeliveryStatus.FAILED)
    records = tuple(
        WorkflowPipelineBatchRecord(
            entity_key=entity_key,
            record_id=d.entity_id or d.id,
            display_key=d.entity_id or d.idempotency_key,
            secondary_key=d.target_system,
            summary=(
                f"External ID: {d.external_ack_id}"
                if d.external_ack_id
                else f"{entity_label} → {d.target_system}"
            ),
            status=d.status.value,
            delivery_status=d.status.value,
        )
        for d in deliveries
    )

    if not deliveries:
        summary = WorkflowRunPipelineSummaryDto(
            stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            headline=f"{entity_label} is already up to date in the target ERP/FSM — no changes to push.",
            records_fetched=1,
            records_processed=1,
            records_quarantined=0,
            records_delivered=0,
            stages=(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                    headline=f"{entity_label} sync triggered",
                    detail="Loaded canonical record snapshot for diff comparison.",
                    record_count=1,
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.WORKFLOW.value,
                    label="Process",
                    outcome=PipelineStageOutcomeKind.UNCHANGED_SKIPPED,
                    headline="Already up to date (unchanged)",
                    detail="Canonical hash matched the Global Entity Map — outbound push safely skipped.",
                    record_count=1,
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.OUTBOUND.value,
                    label="Outbound",
                    outcome=PipelineStageOutcomeKind.UNCHANGED_SKIPPED,
                    headline="No push needed",
                    detail="Target system already holds the latest version.",
                    record_count=0,
                ),
            ),
        )
    else:
        first = deliveries[0]
        out_outcome = (
            PipelineStageOutcomeKind.FAILED
            if failed_cnt > 0
            else (
                PipelineStageOutcomeKind.DELIVERED
                if delivered_cnt > 0
                else PipelineStageOutcomeKind.RUNNING
            )
        )
        summary = WorkflowRunPipelineSummaryDto(
            stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            headline=(
                f"Synced {entity_label} to {first.target_system}"
                + (f" ({first.external_ack_id})." if first.external_ack_id else ".")
                if delivered_cnt > 0
                else f"{entity_label} sync to {first.target_system} ended with status {first.status.value}."
            ),
            records_fetched=len(deliveries),
            records_processed=len(deliveries),
            records_quarantined=failed_cnt,
            records_delivered=delivered_cnt,
            stages=(
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.INBOUND.value,
                    label="Inbound",
                    outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                    headline=f"{entity_label} change detected",
                    record_count=len(deliveries),
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.WORKFLOW.value,
                    label="Process",
                    outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                    headline=f"Mapped for {first.target_system}",
                    record_count=len(deliveries),
                ),
                WorkflowStageSummaryDto(
                    stage_id=PipelineStageId.OUTBOUND.value,
                    label="Outbound",
                    outcome=out_outcome,
                    headline=(
                        f"{first.target_system} · delivered"
                        if delivered_cnt > 0
                        else f"{first.target_system} · {first.status.value}"
                    ),
                    record_count=delivered_cnt,
                ),
            ),
        )

    effective_trace = (
        raw_event.trace_id if raw_event is not None and raw_event.trace_id else None
    ) or next((d.trace_id for d in deliveries if d.trace_id), None)
    return WorkflowPipelineContext(
        trace_id=effective_trace,
        correlation_id=fallback_corr_id or workflow_id,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=records,
        batch_records_total=len(records),
        pipeline_summary=summary,
    )


__all__ = ["enrich_outbound_entity_sync_workflow"]
