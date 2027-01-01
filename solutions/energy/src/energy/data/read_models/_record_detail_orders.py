"""ServiceOrder and WorkOrder record-detail loaders with trace_id-first lineage linking."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry
from energy.data.read_models._record_detail_ops import _RecordDetailRepos, _RecordDetailResult
from energy.domain.models import EnergyEntity


async def load_service_order_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load ServiceOrder detail along with GEM entries, deliveries, and raw event."""
    service_order = await repos.ops_repo.get_service_order_by_id_or_external(clean_id)
    if service_order is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(service_order.source_event_id)
        if service_order.source_event_id
        else (
            await repos.raw_repo.get_by_trace_id(service_order.trace_id)
            if service_order.trace_id
            else None
        )
    )
    gem_entries = tuple(
        await repos.gem_repo.list_for_canonical_row(
            entity_type=EnergyEntity.SERVICE_ORDER,
            canonical_row_id=service_order.id,
        )
    )
    deliveries_map: dict[str, DeliveryLedgerEntry] = {
        d.id: d
        for d in await repos.delivery_repo.find_matching_queries(
            (
                service_order.trace_id or "",
                service_order.id,
                service_order.external_order_id,
                service_order.correlation_id or "",
            ),
            limit=25,
        )
    }
    resolved_so_trace = (
        service_order.trace_id
        or (raw_event.trace_id if raw_event is not None else None)
        or next((d.trace_id for d in deliveries_map.values() if d.trace_id), None)
    )
    return _RecordDetailResult(
        resolved_id=service_order.id,
        trace_id=resolved_so_trace,
        correlation_key=service_order.correlation_id or service_order.id,
        service_order=service_order,
        raw_event=raw_event,
        deliveries=tuple(deliveries_map.values()),
        gem_entries=gem_entries,
    )


async def load_work_order_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load WorkOrder detail along with GEM entries, deliveries, and raw event."""
    work_order = await repos.ops_repo.get_work_order_by_id_or_external(clean_id)
    if work_order is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(work_order.source_event_id)
        if work_order.source_event_id
        else (
            await repos.raw_repo.get_by_trace_id(work_order.trace_id)
            if work_order.trace_id
            else None
        )
    )
    gem_entries = tuple(
        await repos.gem_repo.list_for_canonical_row(
            entity_type=EnergyEntity.WORK_ORDER,
            canonical_row_id=work_order.id,
        )
    )
    deliveries_map: dict[str, DeliveryLedgerEntry] = {
        d.id: d
        for d in await repos.delivery_repo.find_matching_queries(
            (
                work_order.trace_id or "",
                work_order.id,
                work_order.external_work_order_id,
                work_order.correlation_id or "",
            ),
            limit=25,
        )
    }
    resolved_wo_trace = (
        work_order.trace_id
        or (raw_event.trace_id if raw_event is not None else None)
        or next((d.trace_id for d in deliveries_map.values() if d.trace_id), None)
    )
    return _RecordDetailResult(
        resolved_id=work_order.id,
        trace_id=resolved_wo_trace,
        correlation_key=work_order.correlation_id or work_order.id,
        work_order=work_order,
        raw_event=raw_event,
        deliveries=tuple(deliveries_map.values()),
        gem_entries=gem_entries,
    )


__all__ = ["load_service_order_detail", "load_work_order_detail"]
