"""Consumer record-detail loader wiring Inbound raw_event_audit, GEM, and Outbound deliveries."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry
from energy.data.read_models._record_detail_ops import _RecordDetailRepos, _RecordDetailResult
from energy.domain.models import EnergyEntity


async def load_consumer_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load Consumer detail with Cross-App GEM entries, Outbound deliveries, and Inbound raw event."""
    consumer = await repos.ops_repo.get_consumer_by_id_or_account(clean_id)
    if consumer is None:
        return None

    gem_entries = tuple(
        await repos.gem_repo.list_by_group(
            entity_type=EnergyEntity.CONSUMER.value,
            group_id=consumer.group_id,
        )
        if consumer.group_id
        else await repos.gem_repo.list_for_canonical_row(
            entity_type=EnergyEntity.CONSUMER.value,
            canonical_row_id=consumer.id,
        )
    )

    query_keys: list[str] = [consumer.id, consumer.account_number]
    if consumer.group_id:
        query_keys.append(consumer.group_id)
    trace_candidates: list[str] = []
    for entry in sorted(gem_entries, key=lambda e: e.updated_at_utc, reverse=True):
        if entry.last_trace_id and entry.last_trace_id not in trace_candidates:
            trace_candidates.append(entry.last_trace_id)
            query_keys.append(entry.last_trace_id)

    dedup_queries = tuple(dict.fromkeys(k for k in query_keys if k and k.strip()))
    deliveries_by_id: dict[str, DeliveryLedgerEntry] = {}
    if dedup_queries:
        for dlv in await repos.delivery_repo.find_matching_queries(dedup_queries, limit=50):
            deliveries_by_id[dlv.id] = dlv
    deliveries = tuple(sorted(deliveries_by_id.values(), key=lambda d: (d.created_at_utc, d.id)))
    for dlv in reversed(deliveries):
        if dlv.trace_id and dlv.trace_id not in trace_candidates:
            trace_candidates.append(dlv.trace_id)

    raw_event = (
        await repos.raw_repo.get_by_id(consumer.source_event_id)
        if consumer.source_event_id
        else None
    )
    if raw_event is None:
        for candidate_trace in trace_candidates:
            raw_event = await repos.raw_repo.get_by_trace_id(candidate_trace)
            if raw_event is not None:
                break

    resolved_trace_id = (
        raw_event.trace_id
        if raw_event is not None and raw_event.trace_id
        else (trace_candidates[0] if trace_candidates else None)
    )
    return _RecordDetailResult(
        resolved_id=consumer.id,
        trace_id=resolved_trace_id,
        correlation_key=consumer.account_number,
        consumer=consumer,
        raw_event=raw_event,
        deliveries=deliveries,
        gem_entries=gem_entries,
    )


__all__ = ["load_consumer_detail"]
