"""Entity-specific record ingestor handlers registered per EnergyEntity."""

from __future__ import annotations

from energy.domain.models import (
    ConsumerRepositoryPort,
    GridTopologyRepositoryPort,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    PremiseRepositoryPort,
    ServiceOrderRepositoryPort,
    ServicePointRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.mappers.ingestors.consumer_ingestor import ConsumerRecordIngestor
from energy.mappers.ingestors.contracts import (
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
    IngestedRecordRef,
)
from energy.mappers.ingestors.grid_topology_ingestor import (
    GridTopologyRecordIngestor,
)
from energy.mappers.ingestors.interval_reading_ingestor import (
    IntervalReadingRecordIngestor,
)
from energy.mappers.ingestors.meter_asset_ingestor import MeterAssetRecordIngestor
from energy.mappers.ingestors.meter_hes_binding_ingestor import (
    MeterHesBindingRecordIngestor,
)
from energy.mappers.ingestors.premise_ingestor import PremiseRecordIngestor
from energy.mappers.ingestors.service_order_ingestor import (
    ServiceOrderRecordIngestor,
)
from energy.mappers.ingestors.service_point_ingestor import (
    ServicePointRecordIngestor,
)
from energy.mappers.ingestors.work_order_ingestor import WorkOrderRecordIngestor


def build_default_entity_ingestor_registry(
    *,
    consumer_repo: ConsumerRepositoryPort,
    premise_repo: PremiseRepositoryPort,
    service_point_repo: ServicePointRepositoryPort,
    meter_asset_repo: MeterAssetRepositoryPort,
    hes_binding_repo: MeterHesBindingRepositoryPort,
    grid_topology_repo: GridTopologyRepositoryPort,
    service_order_repo: ServiceOrderRepositoryPort,
    work_order_repo: WorkOrderRepositoryPort,
) -> EntityRecordIngestorRegistry:
    """Assemble the default Strategy registry mapping canonical entity types to table ingestors."""
    return EntityRecordIngestorRegistry(
        (
            ConsumerRecordIngestor(consumer_repo),
            PremiseRecordIngestor(premise_repo),
            ServicePointRecordIngestor(service_point_repo),
            MeterAssetRecordIngestor(meter_asset_repo),
            MeterHesBindingRecordIngestor(hes_binding_repo),
            GridTopologyRecordIngestor(grid_topology_repo),
            ServiceOrderRecordIngestor(service_order_repo),
            WorkOrderRecordIngestor(work_order_repo),
            IntervalReadingRecordIngestor(),
        )
    )


__all__ = [
    "ConsumerRecordIngestor",
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "GridTopologyRecordIngestor",
    "IngestedRecordRef",
    "IntervalReadingRecordIngestor",
    "MeterAssetRecordIngestor",
    "MeterHesBindingRecordIngestor",
    "PremiseRecordIngestor",
    "ServiceOrderRecordIngestor",
    "ServicePointRecordIngestor",
    "WorkOrderRecordIngestor",
    "build_default_entity_ingestor_registry",
]
