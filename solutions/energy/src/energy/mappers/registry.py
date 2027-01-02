"""Open-Closed Energy source-entity mapping registry (App-Native -> Canonical Energy)."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from energy.domain.models import EnergyEntity

_APP_SOURCE_MAPPINGS: tuple[tuple[str, Mapping[str, EnergyEntity]], ...] = (
    (
        "sap_isu",
        {
            "BusinessPartner": EnergyEntity.CONSUMER,
            "Consumers": EnergyEntity.CONSUMER,
            "Premise": EnergyEntity.PREMISE,
            "Premises": EnergyEntity.PREMISE,
            "Installation": EnergyEntity.SERVICE_POINT,
            "ServicePoints": EnergyEntity.SERVICE_POINT,
            "Device": EnergyEntity.METER_ASSET,
            "MeterAssets": EnergyEntity.METER_ASSET,
            "ServiceOrder": EnergyEntity.SERVICE_ORDER,
            "ServiceOrders": EnergyEntity.SERVICE_ORDER,
            "WorkOrder": EnergyEntity.WORK_ORDER,
            "WorkOrders": EnergyEntity.WORK_ORDER,
        },
    ),
    (
        "oracle_ccb",
        {
            "Accounts": EnergyEntity.CONSUMER,
            "Consumers": EnergyEntity.CONSUMER,
            "Premises": EnergyEntity.PREMISE,
            "ServicePoints": EnergyEntity.SERVICE_POINT,
            "MeterAssets": EnergyEntity.METER_ASSET,
            "ServiceOrders": EnergyEntity.SERVICE_ORDER,
            "WorkOrders": EnergyEntity.WORK_ORDER,
        },
    ),
    (
        "ibm_maximo",
        {
            "WorkOrders": EnergyEntity.WORK_ORDER,
            "ServiceOrders": EnergyEntity.SERVICE_ORDER,
        },
    ),
    (
        "utility_oms",
        {
            "WorkOrders": EnergyEntity.WORK_ORDER,
            "ServiceOrders": EnergyEntity.SERVICE_ORDER,
        },
    ),
    (
        "esri_gis",
        {
            "NetworkTopology": EnergyEntity.GRID_TOPOLOGY,
            "GridTopology": EnergyEntity.GRID_TOPOLOGY,
            "Premises": EnergyEntity.PREMISE,
        },
    ),
    ("oracle_mdm", {"IntervalReadings": EnergyEntity.INTERVAL_READINGS}),
    ("itron_ee", {"IntervalReadings": EnergyEntity.INTERVAL_READINGS}),
    (
        "itron",
        {
            "EndpointBindings": EnergyEntity.METER_HES_BINDING,
            "MeterHesBindings": EnergyEntity.METER_HES_BINDING,
            "IntervalReadings": EnergyEntity.INTERVAL_READINGS,
        },
    ),
    (
        "landis_gyr",
        {
            "EndpointBindings": EnergyEntity.METER_HES_BINDING,
            "MeterHesBindings": EnergyEntity.METER_HES_BINDING,
            "IntervalReadings": EnergyEntity.INTERVAL_READINGS,
        },
    ),
    (
        "siemens",
        {
            "EndpointBindings": EnergyEntity.METER_HES_BINDING,
            "MeterHesBindings": EnergyEntity.METER_HES_BINDING,
            "IntervalReadings": EnergyEntity.INTERVAL_READINGS,
        },
    ),
    (
        "sensus",
        {
            "EndpointBindings": EnergyEntity.METER_HES_BINDING,
            "MeterHesBindings": EnergyEntity.METER_HES_BINDING,
            "IntervalReadings": EnergyEntity.INTERVAL_READINGS,
        },
    ),
    (
        "zonos",
        {
            "EndpointBindings": EnergyEntity.METER_HES_BINDING,
            "MeterHesBindings": EnergyEntity.METER_HES_BINDING,
            "IntervalReadings": EnergyEntity.INTERVAL_READINGS,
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
