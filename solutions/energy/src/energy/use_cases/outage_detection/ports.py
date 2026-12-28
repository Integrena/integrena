"""Outbound OMS publisher port for the outage_detection vertical slice."""

from __future__ import annotations

from typing import Protocol

from connectors.apps.oms.client import OMS_TARGET_SYSTEM
from connectors.runtime.outbound import OutageAlertReceipt
from energy.domain.models import MeterEvent
from seedwork import DomainError, Result


class OmsPublisherPort(Protocol):
    """Low-latency Outage Management System publisher."""

    @property
    def target_system(self) -> str: ...

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]: ...


__all__ = ["OMS_TARGET_SYSTEM", "OmsPublisherPort", "OutageAlertReceipt"]
