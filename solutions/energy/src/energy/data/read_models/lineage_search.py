"""Energy LineageSearchProviderPort adapter projecting 4-stage support search JSON."""

from __future__ import annotations

from datetime import datetime

from energy.data.read_models.lineage_query import (
    GlobalLineageSearchQuery,
    GlobalLineageSearchUseCase,
)
from energy.data.read_models.ports import EnergyOpsStorePort
from runtime.read_model_contracts import LineageSearchProviderPort
from seedwork import DomainError, JsonDict, Result
from strace import TraceStatus


class EnergyLineageSearchProvider(LineageSearchProviderPort):
    """Projects Energy 4-stage support search lineage for Layer-1 /api/v1/lineage/search."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops_store = ops_store

    async def search_lineage(self, *, query: str) -> Result[JsonDict, DomainError]:
        res = await GlobalLineageSearchUseCase(ops_store=self._ops_store).execute(
            GlobalLineageSearchQuery(query=query)
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        dto = res.unwrap()
        meter = dto.meter_asset
        binding = dto.hes_binding
        topo = dto.grid_topology
        return Result.ok(
            {
                "query": dto.query,
                "diagnosis": {
                    "severity": dto.diagnosis.severity.value,
                    "headline": dto.diagnosis.headline,
                    "remediation_hint": dto.diagnosis.remediation_hint,
                },
                "meter_asset": (
                    {
                        "id": meter.id,
                        "meter_serial": meter.meter_serial,
                        "hes_vendor": binding.hes_vendor if binding is not None else None,
                        "hes_endpoint_key": (
                            binding.hes_endpoint_key if binding is not None else None
                        ),
                        "service_point_id": meter.service_point_code,
                        "transformer_id": topo.transformer_id if topo is not None else None,
                        "feeder_id": topo.feeder_id if topo is not None else None,
                        "status": meter.lifecycle_status.value,
                    }
                    if meter is not None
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
                    for b in dto.batches
                ],
                "extraction_job_id": (
                    dto.extraction_job.id if dto.extraction_job is not None else None
                ),
                "extraction_job_status": (
                    dto.extraction_job.status.value if dto.extraction_job is not None else None
                ),
                "deliveries": [
                    {
                        "id": d.id,
                        "target_system": d.target_system,
                        "transport": d.transport.value,
                        "status": d.status.value,
                        "external_ack_id": d.external_ack_id,
                        "http_status_code": d.http_status_code,
                        "error_code": d.error_code,
                    }
                    for d in dto.deliveries
                ],
                "meter_event_ids": [ev.id for ev in dto.meter_events],
                "service_order_id": dto.service_order.id if dto.service_order is not None else None,
                "work_order_id": dto.work_order.id if dto.work_order is not None else None,
                "traces": [
                    {
                        "trace_id": t.trace_id,
                        "parent_trace_id": t.parent_trace_id,
                        "original_trace_id": t.original_trace_id,
                        "correlation_id": t.correlation_id,
                        "status": (
                            t.status.value if isinstance(t.status, TraceStatus) else str(t.status)
                        ),
                        "primary_layer": t.primary_layer,
                        "replay_count": t.replay_count,
                        "created_at": (
                            t.created_at.isoformat()
                            if isinstance(t.created_at, datetime)
                            else t.created_at
                        ),
                    }
                    for t in dto.traces
                ],
            }
        )


__all__ = ["EnergyLineageSearchProvider"]
