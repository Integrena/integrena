"""Explicit SQLAlchemy 2.0 ORM models for the Energy Utility Cell canonical tables."""

from __future__ import annotations

from energy.data.tables._commands import (
    DeviceCommandBatchRecord,
    DeviceCommandRecord,
)
from energy.data.tables._ingestion import (
    BatchManifestRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    MeterEventRecord,
)
from energy.data.tables._master import (
    ConsumerRecord,
    MeterAssetRecord,
    MeterHesBindingRecord,
    PremiseRecord,
    ServicePointRecord,
)
from energy.data.tables._obis import ObisCodeDefinitionRecord
from energy.data.tables._orders_grid import (
    GridTopologyRecord,
    ServiceOrderRecord,
    UtilityCalendarEventRecord,
    WorkOrderRecord,
)
from energy.data.tables._profile_reads import (
    ProfileReadBatchRecord,
    ProfileReadCommandRecord,
)


def register_tables() -> None:
    """No-op hook invoked by ``runtime.migrate`` to ensure Energy ORM tables are registered."""


__all__ = [
    "BatchManifestRecord",
    "ConsumerRecord",
    "DeviceCommandBatchRecord",
    "DeviceCommandRecord",
    "ExtractionJobRecord",
    "ExtractionSliceRecord",
    "GridTopologyRecord",
    "MeterAssetRecord",
    "MeterEventRecord",
    "MeterHesBindingRecord",
    "ObisCodeDefinitionRecord",
    "PremiseRecord",
    "ProfileReadBatchRecord",
    "ProfileReadCommandRecord",
    "ServiceOrderRecord",
    "ServicePointRecord",
    "UtilityCalendarEventRecord",
    "WorkOrderRecord",
    "register_tables",
]
