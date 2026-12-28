"""Declarative activity factory for the universal replay vertical slice."""

from __future__ import annotations

from connectors.runtime.manifest_loader import load_optional_connector_manifest
from energy.data.erp import build_erp_registry_from_context
from energy.data.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConsumerRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.mappers.ingestors import build_default_entity_ingestor_registry
from energy.use_cases.replay.activities import ReplayActivities
from runtime.worker import RuntimeContext


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble universal surgical replay activities across MDM, ERP, OMS, HES, and RawEvent."""
    db = context.db_provider
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )
    meter_asset_repo = DatabaseProviderMeterAssetRepository(db)
    hes_binding_repo = DatabaseProviderMeterHesBindingRepository(db)
    service_order_repo = DatabaseProviderServiceOrderRepository(db)
    work_order_repo = DatabaseProviderWorkOrderRepository(db)
    ingestors = context.entity_ingestors or build_default_entity_ingestor_registry(
        consumer_repo=DatabaseProviderConsumerRepository(db),
        premise_repo=DatabaseProviderPremiseRepository(db),
        service_point_repo=DatabaseProviderServicePointRepository(db),
        meter_asset_repo=meter_asset_repo,
        hes_binding_repo=hes_binding_repo,
        grid_topology_repo=DatabaseProviderGridTopologyRepository(db),
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
    )
    return (
        ReplayActivities(
            extraction_job_repo=DatabaseProviderExtractionJobRepository(db),
            object_storage=context.object_storage,
            batch_manifest_repo=DatabaseProviderBatchManifestRepository(db),
            meter_asset_repo=meter_asset_repo,
            hes_binding_repo=hes_binding_repo,
            delivery_ledger_repo=context.delivery_ledger_repo,
            service_order_repo=service_order_repo,
            work_order_repo=work_order_repo,
            hes_registry=loaded.hes_registry,
            mdm_registry=loaded.mdm_registry,
            erp_registry=build_erp_registry_from_context(context),
            connection_repo=context.connection_repo,
            http_client=context.http_client,
            delivery_executor=context.delivery_executor,
            secret_provider=context.secret_provider,
            oauth2_token_manager=context.oauth2_token_manager,
            mtls_configured=context.mtls_configured,
            raw_event_repo=context.raw_event_repo,
            ingestor_registry=ingestors,
            max_decoded_table_bytes=context.settings.vee_max_decoded_table_bytes,
            clock=context.clock,
        ),
    )


__all__ = ["build_activities"]
