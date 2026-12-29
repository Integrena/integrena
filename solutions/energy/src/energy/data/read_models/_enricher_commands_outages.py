"""Energy workflow pipeline enrichers for Remote Disconnect batches and Outage Escalation sweeps."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from delivery_ledger import DeliveryStatus, SqlAlchemyDeliveryLedgerRepository
from energy.data.repositories import SqlAlchemyOpsReadRepository
from energy.domain.models import DeviceCommandBatch, DeviceCommandStatus, EnergyEntity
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


async def build_device_command_batch_context(
    *,
    ops_repo: SqlAlchemyOpsReadRepository,
    delivery_repo: SqlAlchemyDeliveryLedgerRepository,
    raw_repo: SqlAlchemyRawEventAuditRepository,
    cmd_batch: DeviceCommandBatch,
    clean_wf: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext:
    """Resolve DeviceCommandBatch commands, Inbound Bronze/raw payload, and HES/CIS deliveries."""
    raw_event = (
        await raw_repo.get_by_id(cmd_batch.raw_event_id)
        if cmd_batch.raw_event_id
        else (
            await raw_repo.get_by_trace_id(cmd_batch.trace_id)
            if cmd_batch.trace_id
            else await raw_repo.get_by_correlation_id(fallback_corr_id)
        )
    )
    query_keys = [cmd_batch.id, clean_wf]
    if cmd_batch.trace_id:
        query_keys.append(cmd_batch.trace_id)
    if raw_event is not None and raw_event.trace_id:
        query_keys.append(raw_event.trace_id)
    if raw_event is not None and raw_event.correlation_id:
        query_keys.append(raw_event.correlation_id)
    candidate_deliveries = await delivery_repo.find_matching_queries(tuple(query_keys), limit=100)
    deliveries = tuple(
        d
        for d in candidate_deliveries
        if d.entity_type == EnergyEntity.DEVICE_COMMAND_BATCH and d.entity_id == cmd_batch.id
    )
    commands = await ops_repo.list_device_commands_by_batch(
        cmd_batch.id,
        limit=MAX_WORKFLOW_BATCH_RECORDS,
    )
    dlv_status_by_id: dict[str, str] = {d.id: d.status.value for d in deliveries}
    missing_dlv_ids = [
        cmd.hes_delivery_ledger_id
        for cmd in commands
        if cmd.hes_delivery_ledger_id is not None
        and cmd.hes_delivery_ledger_id not in dlv_status_by_id
    ]
    if missing_dlv_ids:
        for dlv in await delivery_repo.get_by_ids(missing_dlv_ids):
            dlv_status_by_id[dlv.id] = dlv.status.value
    cmd_records = tuple(
        WorkflowPipelineBatchRecord(
            entity_key=EnergyEntity.DEVICE_COMMAND.explorer_key,
            record_id=cmd.id,
            display_key=cmd.meter_serial,
            secondary_key=cmd.meter_serial,
            summary=(
                cmd.outcome_detail
                or (cmd.outcome_reason_code.value if cmd.outcome_reason_code else None)
            ),
            status=cmd.status.value,
            delivery_status=(
                dlv_status_by_id.get(
                    cmd.hes_delivery_ledger_id, WorkflowRecordDeliveryStatus.UNKNOWN.value
                )
                if cmd.hes_delivery_ledger_id is not None
                else (
                    WorkflowRecordDeliveryStatus.SKIPPED.value
                    if cmd.is_terminal
                    else WorkflowRecordDeliveryStatus.PENDING.value
                )
            ),
        )
        for cmd in commands
    )
    effective_trace = (
        cmd_batch.trace_id
        or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
        or next((d.trace_id for d in deliveries if d.trace_id), None)
    )
    effective_corr = (
        raw_event.correlation_id
        if raw_event is not None and raw_event.correlation_id
        else fallback_corr_id
    )
    delivered_cnt = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    blocked_cnt = sum(
        1
        for c in commands
        if c.status in (DeviceCommandStatus.BLOCKED, DeviceCommandStatus.SKIPPED)
    )
    failed_cnt = sum(
        1 for c in commands if c.status in (DeviceCommandStatus.FAILED, DeviceCommandStatus.EXPIRED)
    )
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        headline=(
            f"Evaluated {len(commands):,} disconnect command(s) "
            f"({blocked_cnt:,} policy-blocked/skipped, {delivered_cnt:,} outbound delivery)."
        ),
        records_fetched=len(commands),
        records_processed=len(commands),
        records_quarantined=failed_cnt,
        records_delivered=delivered_cnt,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.INBOUND.value,
                label="Inbound",
                outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                headline=f"{cmd_batch.source_system} · {len(commands):,} command(s)",
                detail=(
                    f"Batch '{cmd_batch.external_batch_id}' received via "
                    f"{cmd_batch.source_transport.value}."
                ),
                record_count=len(commands),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=(
                    PipelineStageOutcomeKind.FAILED
                    if failed_cnt > 0 and failed_cnt == len(commands)
                    else (
                        PipelineStageOutcomeKind.PARTIAL
                        if failed_cnt > 0
                        else PipelineStageOutcomeKind.DATA_PROCESSED
                    )
                ),
                headline=(
                    f"{len(commands):,} evaluated · {blocked_cnt:,} policy-blocked"
                    if blocked_cnt > 0
                    else f"{len(commands):,} command(s) processed"
                ),
                detail=f"Policy '{cmd_batch.policy_key}' applied.",
                record_count=len(commands),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=(
                    PipelineStageOutcomeKind.DELIVERED
                    if delivered_cnt > 0
                    else PipelineStageOutcomeKind.NO_NEW_DATA
                ),
                headline=(
                    f"{delivered_cnt:,} delivery(ies) completed"
                    if delivered_cnt > 0
                    else "No HES dispatch needed"
                ),
                record_count=delivered_cnt,
            ),
        ),
    )
    return WorkflowPipelineContext(
        trace_id=effective_trace,
        correlation_id=effective_corr,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=cmd_records,
        batch_records_total=len(cmd_records),
        pipeline_summary=summary,
    )


async def enrich_remote_disconnect_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    ops_repo = SqlAlchemyOpsReadRepository(session)
    cmd_batch = await ops_repo.get_device_command_batch_by_workflow_id(workflow_id)
    if cmd_batch is None:
        return None
    return await build_device_command_batch_context(
        ops_repo=ops_repo,
        delivery_repo=SqlAlchemyDeliveryLedgerRepository(session),
        raw_repo=SqlAlchemyRawEventAuditRepository(session),
        cmd_batch=cmd_batch,
        clean_wf=workflow_id,
        fallback_corr_id=fallback_corr_id,
    )


async def enrich_outage_escalation_workflow(
    *,
    session: AsyncSession,
    workflow_id: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext | None:
    """Resolve 2-stage (Process -> Outbound) summary for scheduled overdue outage sweeps."""
    ops_repo = SqlAlchemyOpsReadRepository(session)
    delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
    raw_repo = SqlAlchemyRawEventAuditRepository(session)
    matched_events = tuple(
        ev
        for ev in await ops_repo.find_meter_events_matching(
            workflow_id, limit=MAX_WORKFLOW_BATCH_RECORDS
        )
        if ev.escalation_group_workflow_id == workflow_id
    )
    if not matched_events:
        return WorkflowPipelineContext(
            correlation_id=workflow_id,
            pipeline_summary=WorkflowRunPipelineSummaryDto(
                stages_shape=WorkflowPipelineStages.PROCESS_OUTBOUND,
                headline="No overdue outages found during scheduled sweep.",
                records_fetched=0,
                records_processed=0,
                records_quarantined=0,
                records_delivered=0,
                stages=(
                    WorkflowStageSummaryDto(
                        stage_id=PipelineStageId.WORKFLOW.value,
                        label="Process",
                        outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
                        headline="No overdue outages found",
                        detail="Scheduled sweep checked open outages; 0 exceeded the escalation SLA.",
                        record_count=0,
                    ),
                    WorkflowStageSummaryDto(
                        stage_id=PipelineStageId.OUTBOUND.value,
                        label="Outbound",
                        outcome=PipelineStageOutcomeKind.NO_NEW_DATA,
                        headline="No OMS escalation needed",
                        record_count=0,
                    ),
                ),
            ),
        )

    event_trace_id = next(
        (ev.trace_id for ev in matched_events if ev.trace_id and ev.trace_id.strip()),
        None,
    )
    raw_event = (
        await raw_repo.get_by_trace_id(event_trace_id)
        if event_trace_id
        else await raw_repo.get_by_trace_id(workflow_id)
    )
    query_keys: list[str] = [workflow_id]
    if event_trace_id and event_trace_id != workflow_id:
        query_keys.append(event_trace_id)
    if fallback_corr_id and fallback_corr_id != workflow_id:
        query_keys.append(fallback_corr_id)
    deliveries = tuple(await delivery_repo.find_matching_queries(tuple(query_keys), limit=50))
    dlv_status = deliveries[0].status.value if deliveries else None
    delivered_cnt = sum(1 for d in deliveries if d.status is DeliveryStatus.DELIVERED)
    ev_records = tuple(
        WorkflowPipelineBatchRecord(
            entity_key=EnergyEntity.METER_EVENT.explorer_key,
            record_id=ev.id,
            display_key=ev.external_event_id,
            secondary_key=ev.meter_serial,
            summary=" · ".join(
                p for p in (ev.severity.value, ev.feeder_id or "", ev.transformer_id or "") if p
            )
            or None,
            status=ev.status.value,
            delivery_status=dlv_status,
        )
        for ev in matched_events
    )
    resolved_trace = (
        event_trace_id
        or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
        or next((d.trace_id for d in deliveries if d.trace_id), None)
    )
    summary = WorkflowRunPipelineSummaryDto(
        stages_shape=WorkflowPipelineStages.PROCESS_OUTBOUND,
        headline=(
            f"Escalated {len(matched_events):,} overdue outage(s) across "
            f"{delivered_cnt:,} OMS alert delivery(ies)."
        ),
        records_fetched=len(matched_events),
        records_processed=len(matched_events),
        records_quarantined=0,
        records_delivered=delivered_cnt,
        stages=(
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.WORKFLOW.value,
                label="Process",
                outcome=PipelineStageOutcomeKind.DATA_PROCESSED,
                headline=f"{len(matched_events):,} overdue outage(s) grouped",
                detail="Grouped overdue open outages by feeder/transformer for OMS escalation.",
                record_count=len(matched_events),
            ),
            WorkflowStageSummaryDto(
                stage_id=PipelineStageId.OUTBOUND.value,
                label="Outbound",
                outcome=(
                    PipelineStageOutcomeKind.DELIVERED
                    if delivered_cnt > 0
                    else PipelineStageOutcomeKind.FAILED
                ),
                headline=(
                    f"OMS · {delivered_cnt:,} escalation alert(s) delivered"
                    if delivered_cnt > 0
                    else "OMS delivery pending or failed"
                ),
                record_count=delivered_cnt,
            ),
        ),
    )
    return WorkflowPipelineContext(
        trace_id=resolved_trace,
        correlation_id=workflow_id,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=ev_records,
        batch_records_total=len(ev_records),
        pipeline_summary=summary,
    )


__all__ = [
    "build_device_command_batch_context",
    "enrich_outage_escalation_workflow",
    "enrich_remote_disconnect_workflow",
]
