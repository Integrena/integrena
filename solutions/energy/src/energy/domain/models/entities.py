"""Single canonical registry of Energy domain entities and Energy-vertical connection categories."""

from __future__ import annotations

from enum import StrEnum
from types import MappingProxyType


class EnergyEntity(StrEnum):
    """Authoritative canonical Energy entity identifiers (single source of truth)."""

    CONSUMER = "CONSUMER"
    PREMISE = "PREMISE"
    SERVICE_POINT = "SERVICE_POINT"
    METER_ASSET = "METER_ASSET"
    METER_HES_BINDING = "METER_HES_BINDING"
    GRID_TOPOLOGY = "GRID_TOPOLOGY"
    SERVICE_ORDER = "SERVICE_ORDER"
    WORK_ORDER = "WORK_ORDER"
    INTERVAL_READINGS = "INTERVAL_READINGS"
    METER_EVENT = "METER_EVENT"
    METER_EVENT_CLUSTER = "METER_EVENT_CLUSTER"
    DEVICE_COMMAND = "DEVICE_COMMAND"
    DEVICE_COMMAND_BATCH = "DEVICE_COMMAND_BATCH"
    PROFILE_READ_BATCH = "PROFILE_READ_BATCH"
    PROFILE_READ_COMMAND = "PROFILE_READ_COMMAND"
    BATCH = "BATCH"
    EXTRACTION_SLICE = "EXTRACTION_SLICE"
    OBIS_CODE = "OBIS_CODE"

    @property
    def explorer_key(self) -> str:
        """Plural table / query route key for this Energy entity."""
        key = _ENTITY_EXPLORER_KEYS.get(self)
        if key is None:
            raise ValueError(f"EnergyEntity.{self.name} does not expose a Data Explorer table key.")
        return key


_ENTITY_EXPLORER_KEYS: MappingProxyType[EnergyEntity, str] = MappingProxyType(
    {
        EnergyEntity.CONSUMER: "consumers",
        EnergyEntity.PREMISE: "premises",
        EnergyEntity.SERVICE_POINT: "service_points",
        EnergyEntity.METER_ASSET: "meter_assets",
        EnergyEntity.METER_HES_BINDING: "meter_hes_bindings",
        EnergyEntity.GRID_TOPOLOGY: "grid_topology",
        EnergyEntity.SERVICE_ORDER: "service_orders",
        EnergyEntity.WORK_ORDER: "work_orders",
        EnergyEntity.METER_EVENT: "meter_events",
        EnergyEntity.DEVICE_COMMAND: "device_commands",
        EnergyEntity.PROFILE_READ_BATCH: "profile_read_batches",
        EnergyEntity.PROFILE_READ_COMMAND: "profile_read_commands",
        EnergyEntity.INTERVAL_READINGS: "interval_readings",
        EnergyEntity.OBIS_CODE: "obis_codes",
    }
)

SYNCABLE_ENERGY_ENTITIES: frozenset[EnergyEntity] = frozenset(
    {
        EnergyEntity.CONSUMER,
        EnergyEntity.PREMISE,
        EnergyEntity.SERVICE_POINT,
        EnergyEntity.METER_ASSET,
        EnergyEntity.METER_HES_BINDING,
        EnergyEntity.GRID_TOPOLOGY,
        EnergyEntity.SERVICE_ORDER,
        EnergyEntity.WORK_ORDER,
        EnergyEntity.INTERVAL_READINGS,
    }
)


class EntityRecordLifecycleState(StrEnum):
    """CRUD tombstone state for per-app standardized Energy canonical rows."""

    ACTIVE = "ACTIVE"
    DELETED = "DELETED"
    ARCHIVED = "ARCHIVED"


class EnergyConnectionCategory(StrEnum):
    """Energy-vertical external system categories (complements Layer-1 PlatformConnectionCategory)."""

    HES = "HES"
    MDM = "MDM"
    GIS = "GIS"
    EAM = "EAM"
    OMS = "OMS"


__all__ = [
    "SYNCABLE_ENERGY_ENTITIES",
    "EnergyConnectionCategory",
    "EnergyEntity",
    "EntityRecordLifecycleState",
]
