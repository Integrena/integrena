"""Open-Closed Energy WorkflowPipelineEnricherPort registry covering all Energy workflows."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import MappingProxyType

from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAudit
from database import SessionProviderPort
from delivery_ledger import DeliveryLedgerEntry
from energy.data.read_models._enricher_bulk_extract import enrich_bulk_extract_workflow
from energy.data.read_models._enricher_commands_outages import (
    enrich_outage_escalation_workflow,
    enrich_remote_disconnect_workflow,
)
from energy.data.read_models._enricher_erp_sync import enrich_outbound_entity_sync_workflow
from energy.data.read_models._enricher_profile_read import enrich_profile_read_workflow
from energy.data.read_models._enricher_profile_read_async import (
    enrich_profile_read_expiry_sweep_workflow,
    enrich_profile_read_response_workflow,
)
from energy.domain.catalog import EnergyWorkflowType
from energy.domain.models import EnergyEntity, MeterEventStatus
from runtime.read_model_contracts import (
    MAX_WORKFLOW_BATCH_RECORDS,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    WorkflowPipelineEnricherPort,
    extract_workflow_correlation_id,
)

_OUTAGE_WORKFLOW_TOKEN = "Outage"
_PROFILE_READ_WF_PREFIX = "profile-read:"

type _TypedWorkflowEnricherFn = Callable[
    [AsyncSession, str, str, str],
    Awaitable[WorkflowPipelineContext | None],
]


async def _handle_profile_read(
    session: AsyncSession, workflow_id: str, _wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_profile_read_workflow(
        session=session, workflow_id=workflow_id, fallback_corr_id=fallback_corr
    )


async def _handle_profile_read_response(
    session: AsyncSession, workflow_id: str, _wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_profile_read_response_workflow(
        session=session, workflow_id=workflow_id, fallback_corr_id=fallback_corr
    )


async def _handle_profile_read_expiry_sweep(
    session: AsyncSession, workflow_id: str, _wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_profile_read_expiry_sweep_workflow(
        session=session, workflow_id=workflow_id, fallback_corr_id=fallback_corr
    )


async def _handle_bulk_extract(
    session: AsyncSession, workflow_id: str, _wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_bulk_extract_workflow(
        session=session, workflow_id=workflow_id, fallback_corr_id=fallback_corr
    )


async def _handle_remote_disconnect(
    session: AsyncSession, workflow_id: str, _wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_remote_disconnect_workflow(
        session=session, workflow_id=workflow_id, fallback_corr_id=fallback_corr
    )


async def _handle_outage_escalation(
    session: AsyncSession, workflow_id: str, _wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_outage_escalation_workflow(
        session=session, workflow_id=workflow_id, fallback_corr_id=fallback_corr
    )


async def _handle_erp_sync(
    session: AsyncSession, workflow_id: str, wf_type: str, fallback_corr: str
) -> WorkflowPipelineContext | None:
    return await enrich_outbound_entity_sync_workflow(
        session=session,
        workflow_id=workflow_id,
        workflow_type=wf_type,
        fallback_corr_id=fallback_corr,
    )


ENERGY_WORKFLOW_ENRICHER_REGISTRY: Mapping[str, _TypedWorkflowEnricherFn] = MappingProxyType(
    {
        EnergyWorkflowType.INSTANTANEOUS_HESDB_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.INSTANTANEOUS_HESDB_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.INSTANTANEOUS_METER_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.INSTANTANEOUS_METER_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.DAILY_LOAD_HESDB_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.DAILY_LOAD_HESDB_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.DAILY_LOAD_METER_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.DAILY_LOAD_METER_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.DELTA_LOAD_HESDB_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.DELTA_LOAD_HESDB_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.DELTA_LOAD_METER_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.DELTA_LOAD_METER_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.BILLING_HESDB_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.BILLING_HESDB_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.BILLING_METER_PROFILE_READ.value: _handle_profile_read,
        EnergyWorkflowType.BILLING_METER_PROFILE_RESPONSE.value: _handle_profile_read_response,
        EnergyWorkflowType.PROFILE_READ_EXPIRY_SWEEP.value: _handle_profile_read_expiry_sweep,
        EnergyWorkflowType.MDM_HES_EXTRACT.value: _handle_bulk_extract,
        EnergyWorkflowType.HES_VENDOR_EXTRACT_CHILD.value: _handle_bulk_extract,
        EnergyWorkflowType.REMOTE_DISCONNECT_BATCH.value: _handle_remote_disconnect,
        EnergyWorkflowType.OUTAGE_ESCALATION_SWEEP.value: _handle_outage_escalation,
        EnergyWorkflowType.METER_ASSET_SYNC.value: _handle_erp_sync,
        EnergyWorkflowType.SERVICE_ORDER_SYNC.value: _handle_erp_sync,
        EnergyWorkflowType.WORK_ORDER_SYNC.value: _handle_erp_sync,
    }
)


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


class EnergyWorkflowPipelineEnricher(WorkflowPipelineEnricherPort):
    """OCP workflow pipeline enricher dispatching via ENERGY_WORKFLOW_ENRICHER_REGISTRY."""

    def __init__(self, *, db_provider: SessionProviderPort | None = None) -> None:
        self._db_provider = db_provider

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None:
        clean_wf = workflow_id.strip()
        if not clean_wf or self._db_provider is None:
            return None
        fallback_corr = (
            correlation_id.strip()
            if correlation_id and correlation_id.strip()
            else extract_workflow_correlation_id(clean_wf)
        )
        handler = ENERGY_WORKFLOW_ENRICHER_REGISTRY.get(workflow_type.strip())
        async with self._db_provider.read_only_snapshot_session() as session:
            if handler is not None:
                return await handler(session, clean_wf, workflow_type.strip(), fallback_corr)
            if clean_wf.startswith(_PROFILE_READ_WF_PREFIX):
                return await enrich_profile_read_workflow(
                    session=session, workflow_id=clean_wf, fallback_corr_id=fallback_corr
                )
            cmd_ctx = await enrich_remote_disconnect_workflow(
                session=session, workflow_id=clean_wf, fallback_corr_id=fallback_corr
            )
            if cmd_ctx is not None:
                return cmd_ctx
            extract_ctx = await enrich_bulk_extract_workflow(
                session=session, workflow_id=clean_wf, fallback_corr_id=fallback_corr
            )
            if extract_ctx is not None:
                return extract_ctx
            return None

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
    "ENERGY_WORKFLOW_ENRICHER_REGISTRY",
    "EnergyWorkflowPipelineEnricher",
    "extract_workflow_batch_records",
]
