"""Explicit SQLAlchemy Data Mapper repositories for Energy vertical tables."""

from energy.data.repositories.batch_manifest_repository import (
    SqlAlchemyBatchManifestRepository,
    batch_manifest_to_domain,
    batch_manifest_to_record,
)
from energy.data.repositories.consumer_repository import (
    SqlAlchemyConsumerRepository,
    consumer_to_domain,
)
from energy.data.repositories.db_provider_assets import (
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterHesBindingRepository,
)
from energy.data.repositories.db_provider_commands import (
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
)
from energy.data.repositories.db_provider_locations import (
    DatabaseProviderConsumerRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServicePointRepository,
)
from energy.data.repositories.db_provider_ops import (
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderMeterEventRepository,
)
from energy.data.repositories.db_provider_orders import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.data.repositories.device_command_repository import (
    SqlAlchemyDeviceCommandRepository,
    device_command_batch_to_domain,
    device_command_batch_to_record,
    device_command_to_domain,
    device_command_to_record,
)
from energy.data.repositories.disconnect_policy_repository import (
    SqlAlchemyDisconnectPolicyRepository,
)
from energy.data.repositories.extraction_job_repository import (
    SqlAlchemyExtractionJobRepository,
    extraction_job_to_domain,
    extraction_job_to_record,
    extraction_slice_to_domain,
    extraction_slice_to_record,
)
from energy.data.repositories.grid_topology_repository import (
    SqlAlchemyGridTopologyRepository,
    grid_topology_to_domain,
)
from energy.data.repositories.meter_asset_repository import (
    SqlAlchemyMeterAssetRepository,
    meter_asset_to_domain,
    meter_asset_to_record,
)
from energy.data.repositories.meter_event_repository import (
    SqlAlchemyMeterEventRepository,
    meter_event_to_domain,
    meter_event_to_record,
)
from energy.data.repositories.meter_hes_binding_repository import (
    SqlAlchemyMeterHesBindingRepository,
    meter_hes_binding_to_domain,
)
from energy.data.repositories.obis_catalog_db_provider import (
    DatabaseProviderObisCatalogRepository,
)
from energy.data.repositories.obis_catalog_provider import (
    DEFAULT_OBIS_CACHE_TTL_SECONDS,
    CachedObisCatalogProvider,
)
from energy.data.repositories.obis_catalog_repository import (
    SqlAlchemyObisCatalogRepository,
    obis_definition_to_domain,
    obis_definition_to_record,
)
from energy.data.repositories.ops_read import SqlAlchemyOpsReadRepository
from energy.data.repositories.premise_repository import (
    SqlAlchemyPremiseRepository,
    premise_to_domain,
)
from energy.data.repositories.profile_read_db_provider import (
    DatabaseProviderProfileReadRepository,
)
from energy.data.repositories.profile_read_repository import (
    SqlAlchemyProfileReadRepository,
)
from energy.data.repositories.service_order_repository import (
    SqlAlchemyServiceOrderRepository,
    service_order_to_domain,
    service_order_to_record,
)
from energy.data.repositories.service_point_repository import (
    SqlAlchemyServicePointRepository,
    service_point_to_domain,
)
from energy.data.repositories.work_order_repository import (
    SqlAlchemyWorkOrderRepository,
    work_order_to_domain,
    work_order_to_record,
)

__all__ = [
    "DEFAULT_OBIS_CACHE_TTL_SECONDS",
    "CachedObisCatalogProvider",
    "DatabaseProviderBatchManifestRepository",
    "DatabaseProviderConsumerRepository",
    "DatabaseProviderDeviceCommandRepository",
    "DatabaseProviderDisconnectPolicyRepository",
    "DatabaseProviderExtractionJobRepository",
    "DatabaseProviderGridTopologyRepository",
    "DatabaseProviderMeterAssetRepository",
    "DatabaseProviderMeterEventRepository",
    "DatabaseProviderMeterHesBindingRepository",
    "DatabaseProviderObisCatalogRepository",
    "DatabaseProviderPremiseRepository",
    "DatabaseProviderProfileReadRepository",
    "DatabaseProviderServiceOrderRepository",
    "DatabaseProviderServicePointRepository",
    "DatabaseProviderWorkOrderRepository",
    "SqlAlchemyBatchManifestRepository",
    "SqlAlchemyConsumerRepository",
    "SqlAlchemyDeviceCommandRepository",
    "SqlAlchemyDisconnectPolicyRepository",
    "SqlAlchemyExtractionJobRepository",
    "SqlAlchemyGridTopologyRepository",
    "SqlAlchemyMeterAssetRepository",
    "SqlAlchemyMeterEventRepository",
    "SqlAlchemyMeterHesBindingRepository",
    "SqlAlchemyObisCatalogRepository",
    "SqlAlchemyOpsReadRepository",
    "SqlAlchemyPremiseRepository",
    "SqlAlchemyProfileReadRepository",
    "SqlAlchemyServiceOrderRepository",
    "SqlAlchemyServicePointRepository",
    "SqlAlchemyWorkOrderRepository",
    "batch_manifest_to_domain",
    "batch_manifest_to_record",
    "consumer_to_domain",
    "device_command_batch_to_domain",
    "device_command_batch_to_record",
    "device_command_to_domain",
    "device_command_to_record",
    "extraction_job_to_domain",
    "extraction_job_to_record",
    "extraction_slice_to_domain",
    "extraction_slice_to_record",
    "grid_topology_to_domain",
    "meter_asset_to_domain",
    "meter_asset_to_record",
    "meter_event_to_domain",
    "meter_event_to_record",
    "meter_hes_binding_to_domain",
    "obis_definition_to_domain",
    "obis_definition_to_record",
    "premise_to_domain",
    "service_order_to_domain",
    "service_order_to_record",
    "service_point_to_domain",
    "work_order_to_domain",
    "work_order_to_record",
]
