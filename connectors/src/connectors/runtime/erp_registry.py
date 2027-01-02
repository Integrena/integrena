"""Domain-agnostic Open-Closed ERP entity connector port and registry (Root 2)."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from connectors.apps.sap_isu.entities.operations import (
    SAP_ISU_SYSTEM_KEY,
    SapIsuODataEntityClient,
)
from connectors.runtime.manifest_loader import load_optional_connector_manifest
from connectors.runtime.outbound import ErpSyncResult, KeyedAdapterRegistry
from delivery_ledger import DeliveryExecutorPort
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort, SoapClientPort
from seedwork import DomainError, JsonDict, Result
from storage.ports import ClaimCheckPort


class ErpEntityConnectorPort(Protocol):
    """Domain-agnostic outbound ERP/CIS wire client (SAP IS-U, Oracle CC&B, Maximo)."""

    @property
    def target_system(self) -> str: ...

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str | None,
        override: str | None,
    ) -> str | None: ...

    async def upsert_entity(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        endpoint_path: str,
        payload: JsonDict,
        idempotency_key: str,
        correlation_id: str | None,
        contains_pii: bool = True,
    ) -> Result[ErpSyncResult, DomainError]: ...


class ErpConnectorRegistry:
    """Extensible registry mapping ERP/CIS/FSM target_system keys to ErpEntityConnectorPort."""

    def __init__(self, connectors: Sequence[ErpEntityConnectorPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[ErpEntityConnectorPort](
            adapters=connectors,
            key_fn=lambda c: c.target_system,
            entity_label="ERP connector",
            key_attr_name="target_system",
            registry_name="ErpConnectorRegistry",
            invalid_key_code="INVALID_ERP_SYSTEM_KEY",
            duplicate_key_code="DUPLICATE_ERP_SYSTEM_KEY",
            unsupported_key_code="UNSUPPORTED_TARGET_SYSTEM",
        )

    def register(self, connector: ErpEntityConnectorPort) -> Result[None, DomainError]:
        return self._inner.register(connector)

    def register_or_replace(self, connector: ErpEntityConnectorPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(connector)

    def resolve(self, target_system: str) -> Result[ErpEntityConnectorPort, DomainError]:
        return self._inner.resolve(target_system)

    @property
    def registered_systems(self) -> tuple[str, ...]:
        return self._inner.registered_keys


def build_erp_registry_from_manifest(
    *,
    connector_manifest_path: Path | None,
    http_client: HttpClientPort,
    soap_client: SoapClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
    gem_repo: GlobalEntityMapRepositoryPort | None = None,
) -> ErpConnectorRegistry:
    """Assemble ``ErpConnectorRegistry`` from manifest-resolved ERP endpoints."""
    loaded = load_optional_connector_manifest(
        connector_manifest_path,
        http_client=http_client,
        soap_client=soap_client,
        claim_check_router=claim_check_router,
        delivery_executor=delivery_executor,
    )
    connectors: list[ErpEntityConnectorPort] = []
    sap_url = loaded.erp_endpoints.get(SAP_ISU_SYSTEM_KEY)
    if sap_url:
        connectors.append(
            SapIsuODataEntityClient(
                base_url=sap_url,
                http_client=http_client,
                delivery_executor=delivery_executor,
                gem_repo=gem_repo,
                target_system=SAP_ISU_SYSTEM_KEY,
            )
        )
    return ErpConnectorRegistry(connectors)


__all__ = [
    "SAP_ISU_SYSTEM_KEY",
    "ErpConnectorRegistry",
    "ErpEntityConnectorPort",
    "ErpSyncResult",
    "build_erp_registry_from_manifest",
]
