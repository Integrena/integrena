"""Open-Closed Energy Data Explorer record-detail registry and master-data/order loaders."""

from __future__ import annotations

from types import MappingProxyType

from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from connections import SqlAlchemySyncRunRepository
from delivery_ledger import DeliveryLedgerEntry, SqlAlchemyDeliveryLedgerRepository
from energy.data.read_models._record_detail_ops import (
    RecordDetailLoader,
    _RecordDetailRepos,
    _RecordDetailResult,
    load_device_command_detail,
    load_meter_event_detail,
)
from energy.data.read_models._record_detail_orders import (
    load_service_order_detail,
    load_work_order_detail,
)
from energy.data.read_models.ports import RecordDetailSnapshot
from energy.data.repositories import SqlAlchemyOpsReadRepository
from energy.domain.models import (
    BatchManifest,
    Consumer,
    EnergyEntity,
    GridTopology,
    Premise,
    ServicePoint,
)
from entity_map import SqlAlchemyGlobalEntityMapRepository
from strace import (
    SqlAlchemyTraceRecordLinkRepository,
    SqlAlchemyTraceRepository,
    TraceLineageItemDTO,
)


async def _load_consumer_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    consumer = await repos.ops_repo.get_consumer_by_id_or_account(clean_id)
    if consumer is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(consumer.source_event_id)
        if consumer.source_event_id
        else None
    )
    return _RecordDetailResult(
        resolved_id=consumer.id,
        correlation_key=consumer.account_number,
        consumer=consumer,
        raw_event=raw_event,
    )


async def _load_premise_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    premise = await repos.ops_repo.get_premise_by_id_or_code(clean_id)
    if premise is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(premise.source_event_id) if premise.source_event_id else None
    )
    return _RecordDetailResult(
        resolved_id=premise.id,
        correlation_key=premise.premise_code,
        premise=premise,
        raw_event=raw_event,
    )


async def _load_service_point_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    service_point = await repos.ops_repo.get_service_point_by_id_or_code(clean_id)
    if service_point is None:
        return None
    premise: Premise | None = None
    if service_point.premise_code:
        premise = await repos.ops_repo.get_premise_by_id_or_code(service_point.premise_code)
    consumer: Consumer | None = None
    if service_point.account_number:
        consumer = await repos.ops_repo.get_consumer_by_id_or_account(service_point.account_number)
    grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(
        service_point.service_point_code
    )
    raw_event = (
        await repos.raw_repo.get_by_id(service_point.source_event_id)
        if service_point.source_event_id
        else None
    )
    return _RecordDetailResult(
        resolved_id=service_point.id,
        correlation_key=service_point.service_point_code,
        consumer=consumer,
        premise=premise,
        service_point=service_point,
        grid_topology=grid_topology,
        raw_event=raw_event,
    )


async def _load_meter_asset_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    meter = await repos.ops_repo.get_meter_asset_by_id_or_serial(clean_id)
    if meter is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(meter.source_event_id) if meter.source_event_id else None
    )
    hes_binding = await repos.ops_repo.get_meter_hes_binding_by_id_or_serial(meter.meter_serial)
    service_point: ServicePoint | None = None
    grid_topology: GridTopology | None = None
    if meter.service_point_code:
        service_point = await repos.ops_repo.get_service_point_by_id_or_code(
            meter.service_point_code
        )
        grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(
            meter.service_point_code
        )
    gem_entries = tuple(
        await repos.gem_repo.list_for_canonical(
            entity_type=EnergyEntity.METER_ASSET,
            canonical_id=meter.meter_serial,
        )
    )
    deliveries_map: dict[str, DeliveryLedgerEntry] = {
        d.id: d
        for d in await repos.delivery_repo.find_matching_queries(
            (meter.id, meter.meter_serial), limit=25
        )
    }
    batches_map: dict[str, BatchManifest] = {}
    batch_ids = sorted(
        {
            d.entity_id
            for d in deliveries_map.values()
            if d.entity_type == EnergyEntity.BATCH and d.entity_id is not None
        }
    )
    if batch_ids:
        for linked_batch in await repos.ops_repo.list_batches_by_ids(batch_ids):
            batches_map[linked_batch.id] = linked_batch
    for b in await repos.ops_repo.list_batches(correlation_id=meter.meter_serial, limit=10):
        batches_map[b.id] = b
    return _RecordDetailResult(
        resolved_id=meter.id,
        correlation_key=meter.meter_serial,
        service_point=service_point,
        meter_asset=meter,
        hes_binding=hes_binding,
        grid_topology=grid_topology,
        raw_event=raw_event,
        batches=tuple(batches_map.values()),
        deliveries=tuple(deliveries_map.values()),
        gem_entries=gem_entries,
    )


async def _load_hes_binding_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    hes_binding = await repos.ops_repo.get_meter_hes_binding_by_id_or_serial(clean_id)
    if hes_binding is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(hes_binding.source_event_id)
        if hes_binding.source_event_id
        else None
    )
    meter = await repos.ops_repo.get_meter_asset_by_id_or_serial(hes_binding.meter_serial)
    return _RecordDetailResult(
        resolved_id=hes_binding.id,
        correlation_key=hes_binding.meter_serial,
        meter_asset=meter,
        hes_binding=hes_binding,
        raw_event=raw_event,
    )


async def _load_grid_topology_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(clean_id)
    if grid_topology is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(grid_topology.source_event_id)
        if grid_topology.source_event_id
        else None
    )
    service_point = await repos.ops_repo.get_service_point_by_id_or_code(
        grid_topology.service_point_code
    )
    return _RecordDetailResult(
        resolved_id=grid_topology.id,
        correlation_key=grid_topology.service_point_code,
        service_point=service_point,
        grid_topology=grid_topology,
        raw_event=raw_event,
    )


_ENTITY_ALIAS_MAP: MappingProxyType[str, str] = MappingProxyType(
    {
        "consumer": EnergyEntity.CONSUMER.explorer_key,
        EnergyEntity.CONSUMER.explorer_key: EnergyEntity.CONSUMER.explorer_key,
        "premise": EnergyEntity.PREMISE.explorer_key,
        EnergyEntity.PREMISE.explorer_key: EnergyEntity.PREMISE.explorer_key,
        "service_point": EnergyEntity.SERVICE_POINT.explorer_key,
        EnergyEntity.SERVICE_POINT.explorer_key: EnergyEntity.SERVICE_POINT.explorer_key,
        "meter_asset": EnergyEntity.METER_ASSET.explorer_key,
        EnergyEntity.METER_ASSET.explorer_key: EnergyEntity.METER_ASSET.explorer_key,
        "meter_hes_binding": EnergyEntity.METER_HES_BINDING.explorer_key,
        EnergyEntity.METER_HES_BINDING.explorer_key: EnergyEntity.METER_HES_BINDING.explorer_key,
        EnergyEntity.GRID_TOPOLOGY.explorer_key: EnergyEntity.GRID_TOPOLOGY.explorer_key,
        "service_order": EnergyEntity.SERVICE_ORDER.explorer_key,
        EnergyEntity.SERVICE_ORDER.explorer_key: EnergyEntity.SERVICE_ORDER.explorer_key,
        "work_order": EnergyEntity.WORK_ORDER.explorer_key,
        EnergyEntity.WORK_ORDER.explorer_key: EnergyEntity.WORK_ORDER.explorer_key,
        "meter_event": EnergyEntity.METER_EVENT.explorer_key,
        EnergyEntity.METER_EVENT.explorer_key: EnergyEntity.METER_EVENT.explorer_key,
        "device_command": EnergyEntity.DEVICE_COMMAND.explorer_key,
        EnergyEntity.DEVICE_COMMAND.explorer_key: EnergyEntity.DEVICE_COMMAND.explorer_key,
    }
)

_DETAIL_LOADERS: MappingProxyType[str, RecordDetailLoader] = MappingProxyType(
    {
        EnergyEntity.CONSUMER.explorer_key: _load_consumer_detail,
        EnergyEntity.PREMISE.explorer_key: _load_premise_detail,
        EnergyEntity.SERVICE_POINT.explorer_key: _load_service_point_detail,
        EnergyEntity.METER_ASSET.explorer_key: _load_meter_asset_detail,
        EnergyEntity.METER_HES_BINDING.explorer_key: _load_hes_binding_detail,
        EnergyEntity.GRID_TOPOLOGY.explorer_key: _load_grid_topology_detail,
        EnergyEntity.SERVICE_ORDER.explorer_key: load_service_order_detail,
        EnergyEntity.WORK_ORDER.explorer_key: load_work_order_detail,
        EnergyEntity.METER_EVENT.explorer_key: load_meter_event_detail,
        EnergyEntity.DEVICE_COMMAND.explorer_key: load_device_command_detail,
    }
)


def resolve_record_detail_loader(
    entity_type: str,
) -> tuple[str, RecordDetailLoader] | None:
    """Resolve an entity type alias to its canonical key and loader before opening a DB session."""
    clean_type = _ENTITY_ALIAS_MAP.get(entity_type.strip().lower())
    if clean_type is None:
        return None
    loader = _DETAIL_LOADERS.get(clean_type)
    if loader is None:
        return None
    return (clean_type, loader)


async def get_record_detail_snapshot(
    session: AsyncSession,
    *,
    entity_type: str,
    record_id: str,
    resolved: tuple[str, RecordDetailLoader] | None = None,
) -> RecordDetailSnapshot | None:
    """Resolve a canonical entity detail snapshot via the Open-Closed loader registry."""
    clean_id = record_id.strip()
    pair = resolved if resolved is not None else resolve_record_detail_loader(entity_type)
    if pair is None or not clean_id:
        return None
    clean_type, loader = pair
    repos = _RecordDetailRepos(
        ops_repo=SqlAlchemyOpsReadRepository(session),
        delivery_repo=SqlAlchemyDeliveryLedgerRepository(session),
        raw_repo=SqlAlchemyRawEventAuditRepository(session),
        gem_repo=SqlAlchemyGlobalEntityMapRepository(session),
    )
    loaded = await loader(repos, clean_id)
    if loaded is None:
        return None
    traces: tuple[TraceLineageItemDTO, ...] = ()
    trace_repo = SqlAlchemyTraceRepository(session)
    link_repo = SqlAlchemyTraceRecordLinkRepository(session)
    sync_repo = SqlAlchemySyncRunRepository(session)
    effective_trace_id = (
        loaded.trace_id
        or (loaded.raw_event.trace_id if loaded.raw_event is not None else None)
        or next((d.trace_id for d in loaded.deliveries if d.trace_id), None)
        or next((b.trace_id for b in loaded.batches if b.trace_id), None)
    )
    if not effective_trace_id:
        record_links = await link_repo.list_by_record(clean_type, loaded.resolved_id, limit=1)
        if record_links:
            effective_trace_id = record_links[0].trace_id
    if effective_trace_id:
        traces = tuple(await trace_repo.get_trace_lineage(effective_trace_id))
    if not traces and loaded.correlation_key:
        traces = tuple(
            await trace_repo.find_traces_by_correlation_id(loaded.correlation_key, limit=50)
        )
    resolved_workflow_id = loaded.workflow_id
    if resolved_workflow_id is None and effective_trace_id:
        sync_run = await sync_repo.get_run_by_trace_id(effective_trace_id)
        if sync_run is not None and sync_run.temporal_workflow_id:
            resolved_workflow_id = sync_run.temporal_workflow_id
    if (
        resolved_workflow_id is None
        and loaded.raw_event is not None
        and loaded.raw_event.correlation_id
    ):
        sync_run = await sync_repo.get_run_by_correlation_id(loaded.raw_event.correlation_id)
        if sync_run is not None and sync_run.temporal_workflow_id:
            resolved_workflow_id = sync_run.temporal_workflow_id
    return RecordDetailSnapshot(
        entity_type=clean_type,
        record_id=loaded.resolved_id,
        consumer=loaded.consumer,
        premise=loaded.premise,
        service_point=loaded.service_point,
        meter_asset=loaded.meter_asset,
        hes_binding=loaded.hes_binding,
        grid_topology=loaded.grid_topology,
        service_order=loaded.service_order,
        work_order=loaded.work_order,
        meter_event=loaded.meter_event,
        device_command=loaded.device_command,
        device_command_batch=loaded.device_command_batch,
        raw_event=loaded.raw_event,
        batches=loaded.batches,
        deliveries=loaded.deliveries,
        gem_entries=loaded.gem_entries,
        traces=traces,
        workflow_id=resolved_workflow_id,
    )
