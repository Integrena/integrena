"""Connection-backed OMS publisher resolving the active Utility OMS endpoint from Connections."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Protocol

from connections import (
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    resolve_connection_auth,
)
from connectors.runtime.outbound import OutageAlertReceipt
from delivery_ledger import DeliveryExecutorPort
from energy.domain.models import EnergyConnectionCategory, MeterEvent
from energy.use_cases.outage_detection._oms_http_publisher import (
    OmsHttpPublisher,
    resolve_oms_outages_endpoint,
    validate_oms_outages_batch,
)
from energy.use_cases.outage_detection.ports import OMS_TARGET_SYSTEM
from http_client import HttpClientPort, OAuth2TokenManagerPort
from seedwork import ConflictError, DomainError, Result, TransientError, ValidationError


class OmsConnectionLookupPort(Protocol):
    """Minimal read port for resolving the active OMS connection from Connections storage."""

    async def list_connections(self) -> tuple[ConnectionSpec, ...]: ...


class ConnectionBackedOmsPublisher:
    """Resolves the active OMS Connection from storage before publishing (single source of truth)."""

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
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._cache_ttl_seconds = max(0.0, cache_ttl_seconds)
        self._monotonic = monotonic_clock
        self._cache_lock = asyncio.Lock()
        self._cached_connections: tuple[ConnectionSpec, ...] | None = None
        self._cache_expires_at: float = 0.0

    @property
    def target_system(self) -> str:
        return OMS_TARGET_SYSTEM

    async def invalidate_cache(self) -> None:
        """Evict cached OMS connection metadata so credential/endpoint updates take effect immediately."""
        async with self._cache_lock:
            self._cached_connections = None
            self._cache_expires_at = 0.0

    async def _list_connections_cached(self) -> tuple[ConnectionSpec, ...]:
        if self._cache_ttl_seconds <= 0.0:
            return await self._connections.list_connections()
        now = self._monotonic()
        if self._cached_connections is not None and now < self._cache_expires_at:
            return self._cached_connections
        async with self._cache_lock:
            now = self._monotonic()
            if self._cached_connections is not None and now < self._cache_expires_at:
                return self._cached_connections
            loaded = await self._connections.list_connections()
            has_active_oms = any(
                c.category == EnergyConnectionCategory.OMS and c.status is ConnectionStatus.ACTIVE
                for c in loaded
            )
            if has_active_oms:
                self._cached_connections = loaded
                self._cache_expires_at = self._monotonic() + self._cache_ttl_seconds
            else:
                self._cached_connections = None
                self._cache_expires_at = 0.0
            return loaded

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        validation_err = validate_oms_outages_batch(outages)
        if validation_err is not None:
            return Result.fail(validation_err)
        all_connections = await self._list_connections_cached()
        active_oms_list = [
            conn
            for conn in all_connections
            if conn.category == EnergyConnectionCategory.OMS
            and conn.status is ConnectionStatus.ACTIVE
        ]
        if not active_oms_list:
            return Result.fail(
                TransientError(
                    code="OMS_CONNECTION_NOT_CONFIGURED",
                    message="No active OMS connection is configured.",
                    remediation_hint=(
                        "Create and activate a Utility OMS connection in Connections "
                        "(category=OMS, status=ACTIVE)."
                    ),
                )
            )
        if len(active_oms_list) > 1:
            slugs = ", ".join(sorted(c.slug for c in active_oms_list))
            return Result.fail(
                ConflictError(
                    code="AMBIGUOUS_OMS_CONNECTIONS",
                    message=(
                        f"Multiple active OMS connections configured ({slugs}); "
                        "refusing ambiguous outage delivery."
                    ),
                    remediation_hint="Keep exactly one ACTIVE OMS connection per Utility Cell.",
                )
            )
        active_oms = active_oms_list[0]
        if active_oms.protocol is not ConnectionProtocol.REST:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_OMS_PROTOCOL",
                    message=(
                        f"OMS connection '{active_oms.slug}' uses unsupported protocol "
                        f"'{active_oms.protocol.value}' (expected REST)."
                    ),
                    remediation_hint="Configure the Utility OMS connection with protocol=REST.",
                )
            )

        auth_res = await resolve_connection_auth(
            connection_id=active_oms.id,
            auth_type=active_oms.auth_type,
            secret_ref=active_oms.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            await self.invalidate_cache()
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        try:
            endpoint_url = resolve_oms_outages_endpoint(active_oms.endpoint_url)
        except ValueError as exc:
            await self.invalidate_cache()
            return Result.fail(
                ValidationError(
                    code="INVALID_OMS_ENDPOINT_URL",
                    message=f"OMS connection '{active_oms.slug}' has an invalid endpoint_url: {exc}",
                    remediation_hint="Configure a valid HTTP(S) base URL on the OMS connection.",
                )
            )
        delegate = OmsHttpPublisher(
            endpoint_url=endpoint_url,
            http_client=self._http,
            delivery_executor=self._delivery,
            extra_headers=resolved_auth.headers,
            resolved_auth=resolved_auth,
            oauth2_token_manager=self._oauth2_tokens,
        )
        pub_res = await delegate.publish_outages(
            outages,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
            correlation_id=correlation_id,
            cluster_ref_id=cluster_ref_id,
        )
        if pub_res.is_err:
            await self.invalidate_cache()
        return pub_res


__all__ = [
    "ConnectionBackedOmsPublisher",
    "OmsConnectionLookupPort",
    "OmsHttpPublisher",
    "resolve_oms_outages_endpoint",
    "validate_oms_outages_batch",
]
