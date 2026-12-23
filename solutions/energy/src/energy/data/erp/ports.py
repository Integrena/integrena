"""Outbound ERP/CIS sync port for Energy master data and order workflows."""

from __future__ import annotations

from typing import Protocol

from connectors.runtime.outbound import ErpSyncResult
from energy.domain.models import MeterAsset, MeterHesBinding, ServiceOrder, WorkOrder
from seedwork import DomainError, Result


class ErpConnectorPort(Protocol):
    """Outbound ERP/CIS transactional sync adapter (SAP IS-U, Oracle CC&B, Maximo)."""

    @property
    def target_system(self) -> str: ...

    async def sync_service_order(
        self,
        order: ServiceOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]: ...

    async def sync_work_order(
        self,
        order: WorkOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]: ...

    async def sync_meter_asset(
        self,
        asset: MeterAsset,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
        correlation_id: str | None = None,
        hes_binding: MeterHesBinding | None = None,
    ) -> Result[ErpSyncResult, DomainError]: ...


__all__ = ["ErpConnectorPort", "ErpSyncResult"]
