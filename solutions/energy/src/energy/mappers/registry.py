"""Open-Closed Energy source-entity mapping registry (App-Native -> Canonical Energy)."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from energy.domain.models import CanonicalSyncEntityType

_APP_SOURCE_MAPPINGS: tuple[tuple[str, Mapping[str, CanonicalSyncEntityType]], ...] = (
    (
        "sap_isu",
        {
            "BusinessPartner": CanonicalSyncEntityType.CONSUMER,
            "Consumers": CanonicalSyncEntityType.CONSUMER,
            "Premise": CanonicalSyncEntityType.PREMISE,
            "Premises": CanonicalSyncEntityType.PREMISE,
            "Installation": CanonicalSyncEntityType.SERVICE_POINT,
            "ServicePoints": CanonicalSyncEntityType.SERVICE_POINT,
            "Device": CanonicalSyncEntityType.METER_ASSET,
            "MeterAssets": CanonicalSyncEntityType.METER_ASSET,
            "ServiceOrder": CanonicalSyncEntityType.SERVICE_ORDER,
            "ServiceOrders": CanonicalSyncEntityType.SERVICE_ORDER,
            "WorkOrder": CanonicalSyncEntityType.WORK_ORDER,
            "WorkOrders": CanonicalSyncEntityType.WORK_ORDER,
        },
    ),
    (
        "oracle_ccb",
        {
            "Accounts": CanonicalSyncEntityType.CONSUMER,
            "Consumers": CanonicalSyncEntityType.CONSUMER,
            "Premises": CanonicalSyncEntityType.PREMISE,
            "ServicePoints": CanonicalSyncEntityType.SERVICE_POINT,
            "MeterAssets": CanonicalSyncEntityType.METER_ASSET,
            "ServiceOrders": CanonicalSyncEntityType.SERVICE_ORDER,
            "WorkOrders": CanonicalSyncEntityType.WORK_ORDER,
        },
    ),
    (
        "ibm_maximo",
        {
            "WorkOrders": CanonicalSyncEntityType.WORK_ORDER,
            "ServiceOrders": CanonicalSyncEntityType.SERVICE_ORDER,
        },
    ),
    (
        "utility_oms",
        {
            "WorkOrders": CanonicalSyncEntityType.WORK_ORDER,
            "ServiceOrders": CanonicalSyncEntityType.SERVICE_ORDER,
        },
    ),
    (
        "esri_gis",
        {
            "NetworkTopology": CanonicalSyncEntityType.GRID_TOPOLOGY,
            "GridTopology": CanonicalSyncEntityType.GRID_TOPOLOGY,
            "Premises": CanonicalSyncEntityType.PREMISE,
        },
    ),
    ("oracle_mdm", {"IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS}),
    ("itron_ee", {"IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS}),
    (
        "itron",
        {
            "EndpointBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "MeterHesBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS,
        },
    ),
    (
        "landis_gyr",
        {
            "EndpointBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "MeterHesBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS,
        },
    ),
    (
        "siemens",
        {
            "EndpointBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "MeterHesBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS,
        },
    ),
    (
        "sensus",
        {
            "EndpointBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "MeterHesBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS,
        },
    ),
    (
        "zonos",
        {
            "EndpointBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "MeterHesBindings": CanonicalSyncEntityType.METER_HES_BINDING,
            "IntervalReadings": CanonicalSyncEntityType.INTERVAL_READINGS,
        },
    ),
)

ENERGY_SOURCE_ENTITY_MAPPINGS: Mapping[tuple[str, str], str] = MappingProxyType(
    {
        (vendor, entity_name): canonical.value
        for vendor, entities in _APP_SOURCE_MAPPINGS
        for entity_name, canonical in entities.items()
    }
)

__all__ = ["ENERGY_SOURCE_ENTITY_MAPPINGS"]
