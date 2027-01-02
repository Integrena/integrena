"""Declarative Energy entity record ingestor assembly for pull & webhook data ingestion."""

from __future__ import annotations

from connections import EntityRecordIngestorRegistry
from energy.data.repositories import (
    DatabaseProviderConsumerRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.mappers.ingestors import build_default_entity_ingestor_registry
from runtime.worker import RuntimeContext


def build_energy_entity_ingestors(context: RuntimeContext) -> EntityRecordIngestorRegistry:
    """Build the Open-Closed Energy EntityRecordIngestorRegistry for pull & direct stream sync."""
    db = context.db_provider
    return build_default_entity_ingestor_registry(
        consumer_repo=DatabaseProviderConsumerRepository(db),
        premise_repo=DatabaseProviderPremiseRepository(db),
        service_point_repo=DatabaseProviderServicePointRepository(db),
        meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
        hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
        grid_topology_repo=DatabaseProviderGridTopologyRepository(db),
        service_order_repo=DatabaseProviderServiceOrderRepository(db),
        work_order_repo=DatabaseProviderWorkOrderRepository(db),
    )


__all__ = ["build_energy_entity_ingestors"]
