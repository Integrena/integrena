"""Declarative activity factory for the master_data_sync vertical slice."""

from __future__ import annotations

from connections import EntityRecordIngestorRegistry, GenericRestDiscoveryConnector
from energy.data.erp import build_erp_registry_from_context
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
from energy.use_cases.master_data_sync.connection_sync_activities import (
    ConnectionEntitySyncActivities,
)
from energy.use_cases.master_data_sync.gem_activities import GemCrosswalkActivities
from energy.use_cases.master_data_sync.meter_asset_sync_activities import MeterAssetSyncActivities
from energy.use_cases.master_data_sync.service_order_sync_activities import (
    ServiceOrderSyncActivities,
)
from energy.use_cases.master_data_sync.work_order_sync_activities import WorkOrderSyncActivities
from runtime.worker import RuntimeContext


def build_entity_ingestors(context: RuntimeContext) -> EntityRecordIngestorRegistry:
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


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble connection entity sync, meter asset sync, and ERP order sync activities."""
    db = context.db_provider
    meter_asset_repo = DatabaseProviderMeterAssetRepository(db)
    meter_hes_binding_repo = DatabaseProviderMeterHesBindingRepository(db)
    service_order_repo = DatabaseProviderServiceOrderRepository(db)
    work_order_repo = DatabaseProviderWorkOrderRepository(db)
    erp_registry = build_erp_registry_from_context(context)
    ingestor_registry = context.entity_ingestors or build_entity_ingestors(context)
    return (
        GemCrosswalkActivities(gem_repo=context.gem_repo),
        ServiceOrderSyncActivities(
            service_order_repo=service_order_repo,
            erp_registry=erp_registry,
        ),
        WorkOrderSyncActivities(
            work_order_repo=work_order_repo,
            erp_registry=erp_registry,
        ),
        MeterAssetSyncActivities(
            meter_asset_repo=meter_asset_repo,
            erp_registry=erp_registry,
            hes_binding_repo=meter_hes_binding_repo,
        ),
        ConnectionEntitySyncActivities(
            connection_repo=context.connection_repo,
            sync_run_repo=context.sync_run_repo,
            discovery_connector=GenericRestDiscoveryConnector(context.http_client),
            ingestor_registry=ingestor_registry,
            raw_event_repo=context.raw_event_repo,
            object_storage=context.object_storage,
            secret_provider=context.secret_provider,
            oauth2_token_manager=context.oauth2_token_manager,
            mtls_configured=context.mtls_configured,
            trace_repo=context.trace_repo,
            trace_record_link_repo=context.trace_record_link_repo,
        ),
    )


__all__ = ["build_activities", "build_entity_ingestors"]
