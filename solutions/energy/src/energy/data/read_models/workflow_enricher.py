"""Energy WorkflowPipelineEnricherPort resolving DeviceCommandBatch and outage batch records."""

from __future__ import annotations

from collections.abc import Sequence

from audit import RawEventAudit, SqlAlchemyRawEventAuditRepository
from database import SessionProviderPort
from delivery_ledger import DeliveryLedgerEntry, SqlAlchemyDeliveryLedgerRepository
from energy.data.repositories import SqlAlchemyOpsReadRepository
from energy.domain.models import (
    DeviceCommandBatch,
    EnergyEntity,
    MeterEventStatus,
)
from runtime.read_model_contracts import (
    MAX_WORKFLOW_BATCH_RECORDS,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    WorkflowPipelineEnricherPort,
    WorkflowRecordDeliveryStatus,
    extract_workflow_correlation_id,
)

_OUTAGE_WORKFLOW_TOKEN = "Outage"


def extract_workflow_batch_records(
    *,
    deliveries: Sequence[DeliveryLedgerEntry],
    raw_event: RawEventAudit | None,
    workflow_type: str,
) -> tuple[WorkflowPipelineBatchRecord, ...]:
    """Extract normalized Energy batch records linked to one workflow run for drill-down inspection."""
    records: list[WorkflowPipelineBatchRecord] = []
    seen_ids: set[str] = set()

    for dlv in deliveries:
        payload = dlv.request_payload_json
        if not isinstance(payload, dict):
            continue
        raw_outages = payload.get("outages")
        if not isinstance(raw_outages, list):
            continue
        for item in raw_outages:
            if not isinstance(item, dict):
                continue
            out_id = str(item.get("outageId") or "").strip()
            ext_id = str(item.get("externalOutageId") or "").strip()
            rec_id = out_id or ext_id
            if not rec_id or rec_id in seen_ids:
                continue
            seen_ids.add(rec_id)
            meter = str(item.get("meterSerial") or "").strip() or None
            feeder = str(item.get("feederId") or "").strip()
            xfmr = str(item.get("transformerId") or "").strip()
            sev = str(item.get("severity") or "").strip()
            summary_parts = [p for p in (sev, feeder, xfmr) if p]
            records.append(
                WorkflowPipelineBatchRecord(
                    entity_key=EnergyEntity.METER_EVENT.explorer_key,
                    record_id=rec_id,
                    display_key=ext_id or rec_id,
                    secondary_key=meter,
                    summary=" · ".join(summary_parts) if summary_parts else None,
                    status=str(item.get("status") or "").strip() or None,
                    delivery_status=dlv.status.value,
                )
            )
            if len(records) >= MAX_WORKFLOW_BATCH_RECORDS:
                return tuple(records)

    if not records and raw_event is not None and isinstance(raw_event.request_payload_json, dict):
        raw_events = raw_event.request_payload_json.get("events")
        if isinstance(raw_events, list) and _OUTAGE_WORKFLOW_TOKEN in workflow_type:
            for item in raw_events:
                if not isinstance(item, dict):
                    continue
                ext_id = str(item.get("externalEventId") or "").strip()
                if not ext_id or ext_id in seen_ids:
                    continue
                seen_ids.add(ext_id)
                meter = str(item.get("meterSerial") or "").strip() or None
                feeder = str(item.get("feederId") or "").strip()
                sev = str(item.get("severity") or "").strip()
                summary_parts = [p for p in (sev, feeder) if p]
                records.append(
                    WorkflowPipelineBatchRecord(
                        entity_key=EnergyEntity.METER_EVENT.explorer_key,
                        record_id=ext_id,
                        display_key=ext_id,
                        secondary_key=meter,
                        summary=" · ".join(summary_parts) if summary_parts else None,
                        status=MeterEventStatus.OPEN.value,
                        delivery_status=None,
                    )
                )
                if len(records) >= MAX_WORKFLOW_BATCH_RECORDS:
                    break

    return tuple(records)


async def _build_device_command_batch_context(
    *,
    ops_repo: SqlAlchemyOpsReadRepository,
    delivery_repo: SqlAlchemyDeliveryLedgerRepository,
    raw_repo: SqlAlchemyRawEventAuditRepository,
    cmd_batch: DeviceCommandBatch,
    clean_wf: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext:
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
    return WorkflowPipelineContext(
        trace_id=effective_trace,
        correlation_id=effective_corr,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=cmd_records,
    )


class EnergyWorkflowPipelineEnricher(WorkflowPipelineEnricherPort):
    """Enriches workflow detail with Energy DeviceCommandBatch context and outage batch records."""

    def __init__(self, *, db_provider: SessionProviderPort | None = None) -> None:
        self._db_provider = db_provider

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None:
        _ = workflow_type
        clean_wf = workflow_id.strip()
        if not clean_wf or self._db_provider is None:
            return None
        fallback_corr = (
            correlation_id.strip()
            if correlation_id and correlation_id.strip()
            else extract_workflow_correlation_id(clean_wf)
        )
        async with self._db_provider.read_only_snapshot_session() as session:
            ops_repo = SqlAlchemyOpsReadRepository(session)
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            cmd_batch = await ops_repo.get_device_command_batch_by_workflow_id(clean_wf)
            if cmd_batch is not None:
                return await _build_device_command_batch_context(
                    ops_repo=ops_repo,
                    delivery_repo=delivery_repo,
                    raw_repo=raw_repo,
                    cmd_batch=cmd_batch,
                    clean_wf=clean_wf,
                    fallback_corr_id=fallback_corr,
                )
            matched_events = tuple(
                ev
                for ev in await ops_repo.find_meter_events_matching(
                    clean_wf, limit=MAX_WORKFLOW_BATCH_RECORDS
                )
                if ev.escalation_group_workflow_id == clean_wf
            )
            if not matched_events:
                return None
            event_trace_id = next(
                (ev.trace_id for ev in matched_events if ev.trace_id and ev.trace_id.strip()),
                None,
            )
            raw_event = (
                await raw_repo.get_by_trace_id(event_trace_id)
                if event_trace_id
                else await raw_repo.get_by_trace_id(clean_wf)
            )
            if raw_event is None:
                raw_event = await raw_repo.get_by_correlation_id(clean_wf)
            query_keys: list[str] = [clean_wf]
            if event_trace_id and event_trace_id != clean_wf:
                query_keys.append(event_trace_id)
            if fallback_corr and fallback_corr != clean_wf:
                query_keys.append(fallback_corr)
            if raw_event is not None and raw_event.trace_id:
                query_keys.append(raw_event.trace_id)
            deliveries = tuple(
                await delivery_repo.find_matching_queries(tuple(query_keys), limit=50)
            )
            dlv_status = deliveries[0].status.value if deliveries else None
            ev_records = tuple(
                WorkflowPipelineBatchRecord(
                    entity_key=EnergyEntity.METER_EVENT.explorer_key,
                    record_id=ev.id,
                    display_key=ev.external_event_id,
                    secondary_key=ev.meter_serial,
                    summary=" · ".join(
                        p
                        for p in (
                            ev.severity.value,
                            ev.feeder_id or "",
                            ev.transformer_id or "",
                        )
                        if p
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
            return WorkflowPipelineContext(
                trace_id=resolved_trace,
                correlation_id=clean_wf,
                raw_event=raw_event,
                deliveries=deliveries,
                batch_records=ev_records,
            )

    def extract_batch_records(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry],
        raw_event: RawEventAudit | None,
        workflow_type: str,
    ) -> tuple[WorkflowPipelineBatchRecord, ...]:
        return extract_workflow_batch_records(
            deliveries=deliveries,
            raw_event=raw_event,
            workflow_type=workflow_type,
        )


__all__ = [
    "EnergyWorkflowPipelineEnricher",
    "extract_workflow_batch_records",
]
