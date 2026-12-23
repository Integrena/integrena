"""Typed in-memory EnergyOpsStorePort composition root for Energy API unit tests."""

from __future__ import annotations

from collections.abc import Sequence

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy.data.read_models import EnergyOpsStorePort
from energy.domain.models import (
    BatchManifest,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    ExtractionJob,
    ExtractionSlice,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from strace import TraceLineageItemDTO

from ._energy_store_lineage import _EnergyStoreLineageMixin
from ._energy_store_queries import _EnergyStoreQueriesMixin
from ._energy_store_records import _EnergyStoreRecordsMixin


class InMemoryEnergyOpsStore(
    _EnergyStoreQueriesMixin,
    _EnergyStoreLineageMixin,
    _EnergyStoreRecordsMixin,
    EnergyOpsStorePort,
):
    """Typed in-memory EnergyOpsStorePort fake composed from SRP query/lineage/detail mixins."""

    def __init__(
        self,
        *,
        batches: Sequence[BatchManifest] = (),
        jobs: Sequence[ExtractionJob] = (),
        slices: Sequence[ExtractionSlice] = (),
        deliveries: Sequence[DeliveryLedgerEntry] = (),
        meter_events: Sequence[MeterEvent] = (),
        consumers: Sequence[Consumer] = (),
        premises: Sequence[Premise] = (),
        service_points: Sequence[ServicePoint] = (),
        meters: Sequence[MeterAsset] = (),
        hes_bindings: Sequence[MeterHesBinding] = (),
        grid_topology: Sequence[GridTopology] = (),
        service_orders: Sequence[ServiceOrder] = (),
        work_orders: Sequence[WorkOrder] = (),
        device_commands: Sequence[DeviceCommand] = (),
        device_command_batches: Sequence[DeviceCommandBatch] = (),
        raw_events: Sequence[RawEventAudit] = (),
        traces: Sequence[TraceLineageItemDTO] = (),
    ) -> None:
        self.batches: dict[str, BatchManifest] = {b.id: b for b in batches}
        self.jobs: dict[str, ExtractionJob] = {j.id: j for j in jobs}
        self.slices: dict[str, ExtractionSlice] = {s.id: s for s in slices}
        self.deliveries: dict[str, DeliveryLedgerEntry] = {d.id: d for d in deliveries}
        self.meter_events: dict[str, MeterEvent] = {ev.id: ev for ev in meter_events}
        self.consumers: dict[str, Consumer] = {c.account_number: c for c in consumers}
        self.premises: dict[str, Premise] = {p.premise_code: p for p in premises}
        self.service_points: dict[str, ServicePoint] = {
            sp.service_point_code: sp for sp in service_points
        }
        self.meters: dict[str, MeterAsset] = {m.meter_serial: m for m in meters}
        self.hes_bindings: dict[str, MeterHesBinding] = {hb.meter_serial: hb for hb in hes_bindings}
        self.grid_topology: dict[str, GridTopology] = {
            gt.service_point_code: gt for gt in grid_topology
        }
        self.service_orders: dict[str, ServiceOrder] = {s.id: s for s in service_orders}
        self.work_orders: dict[str, WorkOrder] = {w.id: w for w in work_orders}
        self.device_commands: dict[str, DeviceCommand] = {c.id: c for c in device_commands}
        self.device_command_batches: dict[str, DeviceCommandBatch] = {
            b.id: b for b in device_command_batches
        }
        self.raw_events: dict[str, RawEventAudit] = {r.id: r for r in raw_events}
        self.traces: list[TraceLineageItemDTO] = list(traces)
