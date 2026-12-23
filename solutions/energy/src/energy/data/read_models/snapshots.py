"""Immutable Energy API lineage and Data Explorer snapshot DTOs."""

from __future__ import annotations

from dataclasses import dataclass

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy.domain.models import (
    BatchManifest,
    Consumer,
    DataExplorerEntityKey,
    DeviceCommand,
    DeviceCommandBatch,
    ExtractionJob,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from entity_map import GlobalEntityMapEntry
from strace import TraceLineageItemDTO

__all__ = ["DataExplorerEntityKey", "LineageDbSnapshot", "RecordDetailSnapshot"]


@dataclass(frozen=True)
class LineageDbSnapshot:
    """Single-session consistent DB snapshot returned for <2s global lineage search."""

    meter_asset: MeterAsset | None = None
    service_point: ServicePoint | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    batches: tuple[BatchManifest, ...] = ()
    extraction_job: ExtractionJob | None = None
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    meter_events: tuple[MeterEvent, ...] = ()
    service_order: ServiceOrder | None = None
    work_order: WorkOrder | None = None
    traces: tuple[TraceLineageItemDTO, ...] = ()


@dataclass(frozen=True)
class RecordDetailSnapshot:
    """Single-session consistent 4-stage snapshot for a Customer Support Data Explorer record."""

    entity_type: str
    record_id: str
    consumer: Consumer | None = None
    premise: Premise | None = None
    service_point: ServicePoint | None = None
    meter_asset: MeterAsset | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    service_order: ServiceOrder | None = None
    work_order: WorkOrder | None = None
    meter_event: MeterEvent | None = None
    device_command: DeviceCommand | None = None
    device_command_batch: DeviceCommandBatch | None = None
    raw_event: RawEventAudit | None = None
    batches: tuple[BatchManifest, ...] = ()
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    gem_entries: tuple[GlobalEntityMapEntry, ...] = ()
    traces: tuple[TraceLineageItemDTO, ...] = ()
    workflow_id: str | None = None
