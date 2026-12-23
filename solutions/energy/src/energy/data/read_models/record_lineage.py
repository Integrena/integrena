"""Energy RecordLineageResolverPort projecting cross-entity lineage for record detail views."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

from energy.data.read_models.ports import EnergyOpsStorePort
from energy.data.read_models.snapshots import RecordDetailSnapshot
from runtime.entity_specs import PiiVisibilityMode
from runtime.read_model_contracts import (
    DeliveryWorkflowIdResolverPort,
    RecordLineageResolverPort,
    serialize_delivery_lineage_dict,
    serialize_raw_event_lineage_dict,
)
from seedwork import JsonDict
from strace import TraceStatus


def serialize_energy_record_lineage(
    snapshot: RecordDetailSnapshot,
    *,
    pii_masked: bool,
    pii_protected: bool,
    non_pii_lineage_payload: bool,
    workflow_id: str | None,
) -> JsonDict:
    """Project an Energy RecordDetailSnapshot into its JSON lineage payload."""
    lineage_payload_visibility = (
        PiiVisibilityMode.UNMASKED
        if (not pii_masked and (pii_protected or non_pii_lineage_payload))
        else PiiVisibilityMode.MASKED
    )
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
    return {
        "meter_serial": meter_serial,
        "service_point_code": service_point_code,
        "account_number": account_number,
        "premise_code": (
            snapshot.premise.premise_code
            if snapshot.premise is not None
            else (
                snapshot.service_point.premise_code if snapshot.service_point is not None else None
            )
        ),
        "hes_vendor": (
            snapshot.hes_binding.hes_vendor
            if snapshot.hes_binding is not None
            else (
                snapshot.device_command.hes_vendor
                if snapshot.device_command is not None and snapshot.device_command.hes_vendor
                else (snapshot.meter_event.hes_vendor if snapshot.meter_event is not None else None)
            )
        ),
        "hes_endpoint_key": (
            snapshot.hes_binding.hes_endpoint_key if snapshot.hes_binding is not None else None
        ),
        "hes_device_id": (
            snapshot.hes_binding.hes_device_id
            if snapshot.hes_binding is not None
            else (
                snapshot.device_command.hes_device_id
                if snapshot.device_command is not None
                else None
            )
        ),
        "substation_id": (
            snapshot.grid_topology.substation_id if snapshot.grid_topology is not None else None
        ),
        "feeder_id": (
            snapshot.grid_topology.feeder_id
            if snapshot.grid_topology is not None and snapshot.grid_topology.feeder_id
            else (snapshot.meter_event.feeder_id if snapshot.meter_event is not None else None)
        ),
        "transformer_id": (
            snapshot.grid_topology.transformer_id
            if snapshot.grid_topology is not None and snapshot.grid_topology.transformer_id
            else (snapshot.meter_event.transformer_id if snapshot.meter_event is not None else None)
        ),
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
                "external_system": g.external_system,
                "external_id": g.external_id,
                "entity_type": g.entity_type,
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
            return {}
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
            pii_masked=pii_masked,
            pii_protected=pii_protected,
            non_pii_lineage_payload=non_pii_lineage_payload,
            workflow_id=resolved_wf,
        )


__all__ = [
    "EnergyRecordLineageResolver",
    "serialize_energy_record_lineage",
]
