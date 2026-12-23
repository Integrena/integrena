"""Declarative activity factory for the bulk_ami_extract vertical slice."""

from __future__ import annotations

from connectors.runtime.manifest_loader import load_optional_connector_manifest
from energy.data.repositories import (
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderMeterHesBindingRepository,
)
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from runtime.worker import RuntimeContext


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble bulk AMI extraction & MDM Silver egress activities."""
    db = context.db_provider
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )
    return (
        MdmExtractActivities(
            hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
            extraction_job_repo=DatabaseProviderExtractionJobRepository(db),
            hes_registry=loaded.hes_registry,
            object_storage=context.object_storage,
            mdm_registry=loaded.mdm_registry,
            max_decoded_table_bytes=context.settings.vee_max_decoded_table_bytes,
        ),
    )


__all__ = ["build_activities"]
