"""Energy ERP/CIS outbound ports, SAP IS-U adapter, and Open-Closed registry."""

from __future__ import annotations

from connectors.runtime.manifest_loader import load_optional_connector_manifest
from energy.data.erp.erp_registry import ErpConnectorRegistry
from energy.data.erp.ports import ErpConnectorPort, ErpSyncResult
from energy.data.erp.sap_isu_connector import SapIsuErpConnector
from energy.domain.models import TargetSystem
from runtime.worker import RuntimeContext


def build_erp_registry_from_context(context: RuntimeContext) -> ErpConnectorRegistry:
    """Build ERP connector registry from manifest-resolved ERP base URLs."""
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )
    connectors: list[ErpConnectorPort] = []
    sap_url = loaded.erp_endpoints.get(TargetSystem.SAP_ISU.value)
    if sap_url:
        connectors.append(
            SapIsuErpConnector(
                base_url=sap_url,
                http_client=context.http_client,
                delivery_executor=context.delivery_executor,
                gem_repo=context.gem_repo,
            )
        )
    return ErpConnectorRegistry(connectors)


__all__ = [
    "ErpConnectorPort",
    "ErpConnectorRegistry",
    "ErpSyncResult",
    "SapIsuErpConnector",
    "build_erp_registry_from_context",
]
