"""Declarative activity factory for the 4-stage replay vertical slice."""

from __future__ import annotations

from connectors.runtime.manifest_loader import load_optional_connector_manifest
from energy.data.erp import build_erp_registry_from_context
from energy.data.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.use_cases.replay.activities import ReplayActivities
from runtime.worker import RuntimeContext


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble 4-stage surgical replay activities."""
    db = context.db_provider
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )
    return (
        ReplayActivities(
            extraction_job_repo=DatabaseProviderExtractionJobRepository(db),
            object_storage=context.object_storage,
            batch_manifest_repo=DatabaseProviderBatchManifestRepository(db),
            meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
            hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
            delivery_ledger_repo=context.delivery_ledger_repo,
            service_order_repo=DatabaseProviderServiceOrderRepository(db),
            work_order_repo=DatabaseProviderWorkOrderRepository(db),
            hes_registry=loaded.hes_registry,
            mdm_registry=loaded.mdm_registry,
            erp_registry=build_erp_registry_from_context(context),
            max_decoded_table_bytes=context.settings.vee_max_decoded_table_bytes,
        ),
    )


__all__ = ["build_activities"]
