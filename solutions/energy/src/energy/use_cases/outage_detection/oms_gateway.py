"""Thin zero-HTTP OMS outage gateway pairing Energy OMS mapper with Root-2 OMS transport."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Protocol

from connections import ConnectionSecretLookupPort, ResolvedConnectionAuth
from connectors.apps.oms.client import OMS_TARGET_SYSTEM
from connectors.apps.oms.transport import (
    ConnectionBackedOmsTransport,
    OmsConnectionLookupPort,
    OmsHttpTransport,
    resolve_oms_outages_endpoint,
)
from connectors.runtime.outbound import OutageAlertReceipt
from delivery_ledger import DeliveryExecutorPort
from energy.domain.models import EnergyConnectionCategory, MeterEvent
from energy.mappers.oms import build_oms_outage_payload, validate_oms_outages_batch
from http_client import HttpClientPort, OAuth2TokenManagerPort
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


class OmsHttpPublisher(OmsPublisherPort):
    """Thin Energy gateway mapping MeterEvents via energy.mappers.oms -> Root-2 OmsHttpTransport."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        extra_headers: Mapping[str, str] | None = None,
        resolved_auth: ResolvedConnectionAuth | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    ) -> None:
        self._transport = OmsHttpTransport(
            endpoint_url=endpoint_url,
            http_client=http_client,
            delivery_executor=delivery_executor,
            extra_headers=extra_headers,
            resolved_auth=resolved_auth,
            oauth2_token_manager=oauth2_token_manager,
        )

    @property
    def target_system(self) -> str:
        return self._transport.target_system

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        err = validate_oms_outages_batch(outages)
        if err is not None:
            return Result.fail(err)
        entity_type, entity_id, payload = build_oms_outage_payload(
            outages, cluster_ref_id=cluster_ref_id
        )
        return await self._transport.post_outage_payload(
            entity_type=entity_type,
            entity_id=entity_id,
            record_count=len(outages),
            payload=payload,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
            correlation_id=correlation_id,
        )


class ConnectionBackedOmsPublisher(OmsPublisherPort):
    """Thin Energy gateway delegating active OMS connection & HTTP delivery to Root-2 transport."""

    def __init__(
        self,
        *,
        connection_repo: OmsConnectionLookupPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = True,
        cache_ttl_seconds: float = 5.0,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._transport = ConnectionBackedOmsTransport(
            connection_repo=connection_repo,
            http_client=http_client,
            delivery_executor=delivery_executor,
            oms_category=EnergyConnectionCategory.OMS.value,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_configured,
            cache_ttl_seconds=cache_ttl_seconds,
            monotonic_clock=monotonic_clock,
        )

    @property
    def target_system(self) -> str:
        return self._transport.target_system

    async def invalidate_cache(self) -> None:
        await self._transport.invalidate_cache()

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        err = validate_oms_outages_batch(outages)
        if err is not None:
            return Result.fail(err)
        entity_type, entity_id, payload = build_oms_outage_payload(
            outages, cluster_ref_id=cluster_ref_id
        )
        return await self._transport.post_outage_payload(
            entity_type=entity_type,
            entity_id=entity_id,
            record_count=len(outages),
            payload=payload,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
            correlation_id=correlation_id,
        )


__all__ = [
    "OMS_TARGET_SYSTEM",
    "ConnectionBackedOmsPublisher",
    "OmsConnectionLookupPort",
    "OmsHttpPublisher",
    "OmsPublisherPort",
    "OutageAlertReceipt",
    "resolve_oms_outages_endpoint",
]
