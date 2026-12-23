"""Outbound Energy ERP/CIS sync port, SAP IS-U adapter, and Open-Closed registry."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from connectors.apps.sap_isu.entities.operations import (
    SAP_DEVICES_PATH,
    SAP_SERVICE_ORDERS_PATH,
    SAP_WORK_ORDERS_PATH,
    SapIsuODataEntityClient,
)
from connectors.runtime.outbound import ErpSyncResult
from delivery_ledger import DeliveryExecutorPort
from energy.domain.models import (
    DeliverySourceRefType,
    GemEntityType,
    MeterAsset,
    MeterHesBinding,
    ServiceOrder,
    TargetSystem,
    WorkOrder,
)
from energy.mappers.sap_isu import (
    build_meter_asset_payload,
    build_service_order_payload,
    build_work_order_payload,
)
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort
from seedwork import DomainError, Result, ValidationError


def _utc_now() -> datetime:
    return datetime.now(UTC)


class SapIsuErpConnector:
    """Thin Energy ERP adapter pairing Energy canonical mappers with SapIsuODataEntityClient."""

    def __init__(
        self,
        *,
        base_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        gem_repo: GlobalEntityMapRepositoryPort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._client = SapIsuODataEntityClient(
            base_url=base_url,
            http_client=http_client,
            delivery_executor=delivery_executor,
            gem_repo=gem_repo,
            target_system=TargetSystem.SAP_ISU.value,
            clock=clock,
        )

    @property
    def target_system(self) -> str:
        return TargetSystem.SAP_ISU.value

    async def sync_service_order(
        self,
        order: ServiceOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        installation_id = await self._client.resolve_external_id(
            entity_type=GemEntityType.SERVICE_POINT.value,
            canonical_id=order.service_point_id,
            override=external_service_point_id,
        )
        return await self._client.upsert_entity(
            entity_type=GemEntityType.SERVICE_ORDER.value,
            canonical_id=order.id,
            source_ref_type=DeliverySourceRefType.SERVICE_ORDER.value,
            endpoint_path=SAP_SERVICE_ORDERS_PATH,
            payload=build_service_order_payload(order, installation_id=installation_id),
            idempotency_key=idempotency_key,
            correlation_id=order.correlation_id,
        )

    async def sync_work_order(
        self,
        order: WorkOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        installation_id = await self._client.resolve_external_id(
            entity_type=GemEntityType.SERVICE_POINT.value,
            canonical_id=order.service_point_id,
            override=external_service_point_id,
        )
        return await self._client.upsert_entity(
            entity_type=GemEntityType.WORK_ORDER.value,
            canonical_id=order.id,
            source_ref_type=DeliverySourceRefType.WORK_ORDER.value,
            endpoint_path=SAP_WORK_ORDERS_PATH,
            payload=build_work_order_payload(order, installation_id=installation_id),
            idempotency_key=idempotency_key,
            correlation_id=order.correlation_id,
        )

    async def sync_meter_asset(
        self,
        asset: MeterAsset,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
        correlation_id: str | None = None,
        hes_binding: MeterHesBinding | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        if hes_binding is not None and hes_binding.meter_serial != asset.meter_serial:
            return Result.fail(
                ValidationError(
                    code="HES_BINDING_SERIAL_MISMATCH",
                    message=(
                        f"MeterHesBinding serial '{hes_binding.meter_serial}' does not match "
                        f"MeterAsset serial '{asset.meter_serial}'."
                    ),
                    remediation_hint="Resolve the MeterHesBinding for the exact asset.meter_serial.",
                )
            )
        installation_id = await self._client.resolve_external_id(
            entity_type=GemEntityType.SERVICE_POINT.value,
            canonical_id=asset.service_point_code,
            override=external_service_point_id,
        )
        return await self._client.upsert_entity(
            entity_type=GemEntityType.METER_ASSET.value,
            canonical_id=asset.meter_serial,
            source_ref_type=DeliverySourceRefType.METER_ASSET.value,
            endpoint_path=SAP_DEVICES_PATH,
            payload=build_meter_asset_payload(
                asset,
                installation_id=installation_id,
                hes_binding=hes_binding,
            ),
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )


__all__ = ["SapIsuErpConnector"]
