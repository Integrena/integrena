"""Energy workflow pipeline enrichers for async HES profile callback and expiry sweep runs."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from correlation import WorkflowLinkRecord, WorkflowLinkStatus
from delivery_ledger import DeliveryStatus, SqlAlchemyDeliveryLedgerRepository
from energy.domain.models import PROFILE_READ_KAFKA_WORKFLOW_SUFFIX
from runtime.read_model_contracts import (
    PipelineStageId,
    PipelineStageOutcomeKind,
    WorkflowPipelineContext,
    WorkflowPipelineStages,
    WorkflowRunPipelineSummaryDto,
    WorkflowStageSummaryDto,
)


async def enrich_profile_read_response_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    """Resolve Inbound HES webhook, linked command, and Outbound Kafka delivery for a callback run."""
    link = (
        await session.execute(
            select(WorkflowLinkRecord)
            .where(WorkflowLinkRecord.child_workflow_id == workflow_id)
            .order_by(WorkflowLinkRecord.created_at_utc.desc(), WorkflowLinkRecord.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    raw_repo = SqlAlchemyRawEventAuditRepository(session)
    raw_event = (
        await raw_repo.get_by_trace_id(link.child_trace_id)
        if link is not None and link.child_trace_id
        else None
    )
    delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
    keys = [workflow_id]
    if link is not None and link.child_trace_id:
        keys.append(link.child_trace_id)
    if fallback_corr_id:
        keys.append(fallback_corr_id)
    deliveries = tuple(await delivery_repo.find_matching_queries(tuple(keys), limit=20))
    if link is None and raw_event is None and not deliveries:
        return None

    delivered_count = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    link_status = link.status if link is not None else None
    is_suppressed = link_status == WorkflowLinkStatus.LATE_SUPPRESSED.value
    is_failed = link_status == WorkflowLinkStatus.FAILED.value
    proc_outcome = (
        PipelineStageOutcomeKind.NO_NEW_DATA
        if is_suppressed
        else (
            PipelineStageOutcomeKind.FAILED
            if is_failed
            else PipelineStageOutcomeKind.DATA_PROCESSED
        )
    )
    proc_headline = (
        "Late callback suppressed after deadline"
        if is_suppressed
        else ("Async HES callback failed" if is_failed else "Normalized async HES payload")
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
    label = link.item_label if link is not None and link.item_label else workflow_id
    is_kafka_cb = bool(
        (raw_event is not None and raw_event.source_stream_ref)
        or (
            link is not None
            and link.child_workflow_type
            and link.child_workflow_type.endswith(PROFILE_READ_KAFKA_WORKFLOW_SUFFIX)
        )
    )
    transport_label = "Kafka" if is_kafka_cb else "webhook"
    if is_suppressed:
        summary_headline = (
            f"Late HES {transport_label} callback for {label} suppressed after deadline."
        )
    elif is_failed:
        summary_headline = f"HES {transport_label} callback for {label} failed."
    elif delivered_count > 0:
        summary_headline = (
            f"Received HES {transport_label} callback for {label} "
            f"→ Published {delivered_count:,} message(s) to MDM Kafka."
        )
    else:
        summary_headline = f"Received HES {transport_label} callback for {label}."
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        headline=summary_headline,
        records_fetched=1 if raw_event is not None else 0,
        records_processed=1,
        records_quarantined=1 if is_failed else 0,
        records_delivered=delivered_count,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.INBOUND.value,
                label="Inbound",
                outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                headline=f"HES {transport_label} callback · {label}",
                record_count=1 if raw_event is not None else 0,
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=proc_outcome,
                headline=proc_headline,
                record_count=1,
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=out_outcome,
                headline=(
                    f"Published {delivered_count:,} message(s) to Kafka"
                    if delivered_count > 0
                    else "No Kafka delivery recorded"
                ),
                record_count=delivered_count,
            ),
        ),
    )
    effective_trace = (
        (link.child_trace_id if link is not None and link.child_trace_id else None)
        or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
        or next((d.trace_id for d in deliveries if d.trace_id), None)
    )
    corr_key = link.correlation_key if link is not None else fallback_corr_id
    return WorkflowPipelineContext(
        trace_id=effective_trace,
        correlation_id=corr_key,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=(),
        batch_records_total=0,
        pipeline_summary=summary,
    )


async def enrich_profile_read_expiry_sweep_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    """Resolve Outbound EXPIRED Kafka deliveries published during a scheduled expiry sweep."""
    delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
    deliveries = tuple(
        await delivery_repo.find_matching_queries((workflow_id, fallback_corr_id), limit=50)
    )
    delivered_count = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.PROCESS_OUTBOUND,
        headline=(
            f"Published {delivered_count:,} expired command outcome(s) to MDM Kafka."
            if delivered_count > 0
            else "No overdue async profile links expired in this sweep."
        ),
        records_fetched=0,
        records_processed=len(deliveries),
        records_quarantined=0,
        records_delivered=delivered_count,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=(
                    PipelineStageOutcomeKind.DATA_PROCESSED
                    if delivered_count > 0
                    else PipelineStageOutcomeKind.NO_NEW_DATA
                ),
                headline=(
                    f"Claimed {len(deliveries):,} expired command(s)"
                    if deliveries
                    else "No overdue links found"
                ),
                record_count=len(deliveries),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=(
                    PipelineStageOutcomeKind.DELIVERED
                    if delivered_count > 0
                    else PipelineStageOutcomeKind.NO_NEW_DATA
                ),
                headline=(
                    f"Published {delivered_count:,} EXPIRED outcome(s)"
                    if delivered_count > 0
                    else "No Kafka delivery needed"
                ),
                record_count=delivered_count,
            ),
        ),
    )
    return WorkflowPipelineContext(
        trace_id=next((d.trace_id for d in deliveries if d.trace_id), None),
        correlation_id=fallback_corr_id,
        deliveries=deliveries,
        batch_records=(),
        batch_records_total=0,
        pipeline_summary=summary,
    )


__all__ = [
    "enrich_profile_read_expiry_sweep_workflow",
    "enrich_profile_read_response_workflow",
]
