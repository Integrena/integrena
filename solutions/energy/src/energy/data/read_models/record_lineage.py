"""Energy RecordLineageResolverPort projecting cross-entity lineage into Layer-1 context_items."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

from energy.data.read_models.ports import EnergyOpsStorePort
from energy.data.read_models.snapshots import RecordDetailSnapshot
from runtime.entity_specs import PiiVisibilityMode
from runtime.read_model_contracts import (
    DeliveryWorkflowIdResolverPort,
    RecordContextItemDto,
    RecordLineageResolverPort,
    empty_record_lineage_dict,
    serialize_delivery_lineage_dict,
    serialize_raw_event_lineage_dict,
    serialize_record_context_item_dict,
)
from seedwork import JsonDict
from strace import TraceStatus

_ENTITY_METER_ASSETS = "meter_assets"
_ENTITY_SERVICE_POINTS = "service_points"
_ENTITY_PREMISES = "premises"
_ENTITY_CONSUMERS = "consumers"
_ENTITY_METER_EVENTS = "meter_events"


def _build_energy_context_items(
    snapshot: RecordDetailSnapshot,
    *,
    entity_key: str,
    pii_masked: bool,
) -> tuple[RecordContextItemDto, ...]:
    """Project Energy CIM/AMI/HES/OMS cross-entity identifiers into generic context items."""
    meter_serial = (
        snapshot.meter_asset.meter_serial
        if snapshot.meter_asset is not None
        else (
            snapshot.device_command.meter_serial
            if snapshot.device_command is not None
            else (
                snapshot.meter_event.meter_serial
                if snapshot.meter_event is not None
                else (
                    snapshot.hes_binding.meter_serial if snapshot.hes_binding is not None else None
                )
            )
        )
    )
    service_point_code = (
        snapshot.service_point.service_point_code
        if snapshot.service_point is not None
        else (
            snapshot.meter_asset.service_point_code
            if snapshot.meter_asset is not None and snapshot.meter_asset.service_point_code
            else (
                snapshot.device_command.service_point_code
                if snapshot.device_command is not None
                and snapshot.device_command.service_point_code
                else (
                    snapshot.meter_event.service_point_id
                    if snapshot.meter_event is not None
                    else None
                )
            )
        )
    )
    account_number = (
        snapshot.consumer.account_number
        if snapshot.consumer is not None
        else (
            snapshot.service_point.account_number
            if snapshot.service_point is not None and snapshot.service_point.account_number
            else (
                None
                if pii_masked
                else (
                    snapshot.device_command.account_number
                    if snapshot.device_command is not None
                    else None
                )
            )
        )
    )
    premise_code = (
        snapshot.premise.premise_code
        if snapshot.premise is not None
        else (snapshot.service_point.premise_code if snapshot.service_point is not None else None)
    )
    hes_vendor = (
        snapshot.hes_binding.hes_vendor
        if snapshot.hes_binding is not None
        else (
            snapshot.device_command.hes_vendor
            if snapshot.device_command is not None and snapshot.device_command.hes_vendor
            else (snapshot.meter_event.hes_vendor if snapshot.meter_event is not None else None)
        )
    )
    hes_endpoint_key = (
        snapshot.hes_binding.hes_endpoint_key if snapshot.hes_binding is not None else None
    )
    hes_device_id = (
        snapshot.hes_binding.hes_device_id
        if snapshot.hes_binding is not None
        else (
            snapshot.device_command.hes_device_id if snapshot.device_command is not None else None
        )
    )
    substation_id = (
        snapshot.grid_topology.substation_id if snapshot.grid_topology is not None else None
    )
    feeder_id = (
        snapshot.grid_topology.feeder_id
        if snapshot.grid_topology is not None and snapshot.grid_topology.feeder_id
        else (snapshot.meter_event.feeder_id if snapshot.meter_event is not None else None)
    )
    transformer_id = (
        snapshot.grid_topology.transformer_id
        if snapshot.grid_topology is not None and snapshot.grid_topology.transformer_id
        else (snapshot.meter_event.transformer_id if snapshot.meter_event is not None else None)
    )

    items: list[RecordContextItemDto] = []
    if meter_serial and entity_key != _ENTITY_METER_ASSETS:
        items.append(
            RecordContextItemDto(
                key="meter_serial",
                label="Meter Serial",
                value=meter_serial,
                target_entity_key=_ENTITY_METER_ASSETS,
                target_record_id=meter_serial,
            )
        )
    if service_point_code:
        items.append(
            RecordContextItemDto(
                key="service_point_code",
                label="Service Point",
                value=service_point_code,
                target_entity_key=_ENTITY_SERVICE_POINTS,
                target_record_id=service_point_code,
            )
        )
    if premise_code:
        items.append(
            RecordContextItemDto(
                key="premise_code",
                label="Premise Code",
                value=premise_code,
                target_entity_key=_ENTITY_PREMISES,
                target_record_id=premise_code,
            )
        )
    if account_number:
        items.append(
            RecordContextItemDto(
                key="account_number",
                label="Account Number",
                value=account_number,
                target_entity_key=_ENTITY_CONSUMERS,
                target_record_id=account_number,
            )
        )
    if hes_vendor:
        binding_display = f"{hes_vendor} ({hes_endpoint_key})" if hes_endpoint_key else hes_vendor
        items.append(
            RecordContextItemDto(
                key="hes_binding",
                label="HES Binding",
                value=binding_display,
            )
        )
    if hes_device_id:
        items.append(
            RecordContextItemDto(key="hes_device_id", label="HES Device ID", value=hes_device_id)
        )
    if substation_id:
        items.append(
            RecordContextItemDto(key="substation_id", label="Substation", value=substation_id)
        )
    if feeder_id:
        items.append(
            RecordContextItemDto(
                key="feeder_id",
                label="Feeder",
                value=feeder_id,
                search_entity_key=_ENTITY_METER_EVENTS,
                search_query=feeder_id,
            )
        )
    if transformer_id:
        items.append(
            RecordContextItemDto(key="transformer_id", label="Transformer", value=transformer_id)
        )
    return tuple(items)


def serialize_energy_record_lineage(
    snapshot: RecordDetailSnapshot,
    *,
    entity_key: str = "",
    pii_masked: bool,
    pii_protected: bool,
    non_pii_lineage_payload: bool,
    workflow_id: str | None,
) -> JsonDict:
    """Project an Energy RecordDetailSnapshot into the generic Layer-1 lineage payload."""
    lineage_payload_visibility = (
        PiiVisibilityMode.UNMASKED
        if (not pii_masked and (pii_protected or non_pii_lineage_payload))
        else PiiVisibilityMode.MASKED
    )
    context_items = _build_energy_context_items(
        snapshot,
        entity_key=entity_key,
        pii_masked=pii_masked,
    )
    return {
        "context_items": [serialize_record_context_item_dict(item) for item in context_items],
        "workflow_id": workflow_id,
        "raw_event": (
            serialize_raw_event_lineage_dict(
                snapshot.raw_event,
                visibility_mode=lineage_payload_visibility,
            )
            if snapshot.raw_event is not None
            else None
        ),
        "batches": [
            {
                "id": b.id,
                "hes_vendor": b.hes_vendor,
                "bronze_uri": b.bronze_uri,
                "bronze_sha256": b.bronze_sha256,
                "silver_uri": b.silver_uri,
                "status": b.status.value,
                "raw_row_count": b.raw_row_count,
                "valid_row_count": b.valid_row_count,
                "quarantined_row_count": b.quarantined_row_count,
            }
            for b in snapshot.batches
        ],
        "deliveries": [
            serialize_delivery_lineage_dict(
                d,
                visibility_mode=lineage_payload_visibility,
            )
            for d in snapshot.deliveries
        ],
        "gem_entries": [
            {
                "id": g.id,
                "group_id": g.group_id,
                "connection_id": g.connection_id,
                "external_system": g.external_system,
                "external_entity": g.external_entity,
                "external_id": g.external_id,
                "entity_type": g.entity_type,
                "lifecycle_state": g.lifecycle_state.value,
                "last_operation": g.last_operation.value,
                "sync_status": g.sync_status.value,
                "last_trace_id": g.last_trace_id,
                "last_error_code": g.last_error_code,
                "last_error_summary": g.last_error_summary,
            }
            for g in snapshot.gem_entries
        ],
        "traces": [
            {
                "trace_id": t.trace_id,
                "parent_trace_id": t.parent_trace_id,
                "original_trace_id": t.original_trace_id,
                "correlation_id": t.correlation_id,
                "status": (t.status.value if isinstance(t.status, TraceStatus) else str(t.status)),
                "primary_layer": t.primary_layer,
                "replay_count": t.replay_count,
                "created_at": (
                    t.created_at.isoformat() if isinstance(t.created_at, datetime) else t.created_at
                ),
            }
            for t in snapshot.traces
        ],
    }


class EnergyRecordLineageResolver(RecordLineageResolverPort):
    """Resolves cross-entity CIM/AMI/OMS/HES lineage for Layer-1 PlatformEntityCatalogService."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._delivery_workflow_id_resolver = delivery_workflow_id_resolver

    async def resolve_record_lineage(
        self,
        *,
        entity_key: str,
        record_id: str,
        raw_row: Mapping[str, object],
        pii_masked: bool,
        non_pii_lineage_payload: bool,
        pii_protected: bool,
    ) -> JsonDict:
        _ = raw_row
        snapshot = await self._ops_store.get_record_detail_snapshot(
            entity_type=entity_key,
            record_id=record_id,
        )
        if snapshot is None:
            return empty_record_lineage_dict()
        resolved_wf = snapshot.workflow_id
        if resolved_wf is None and self._delivery_workflow_id_resolver is not None:
            first_corr_dlv = next(
                (d for d in snapshot.deliveries if d.correlation_id and d.correlation_id.strip()),
                None,
            )
            if first_corr_dlv is not None:
                resolved_wf = self._delivery_workflow_id_resolver.derive_workflow_id(first_corr_dlv)
        return serialize_energy_record_lineage(
            snapshot,
            entity_key=entity_key,
            pii_masked=pii_masked,
            pii_protected=pii_protected,
            non_pii_lineage_payload=non_pii_lineage_payload,
            workflow_id=resolved_wf,
        )


__all__ = [
    "EnergyRecordLineageResolver",
    "serialize_energy_record_lineage",
]
