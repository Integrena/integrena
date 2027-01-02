"""Multi-vendor domain-agnostic OMS HTTP transport with Two-Phase DeliveryLedger & OAuth2 rotation."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import Protocol

from connections import (
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    ResolvedConnectionAuth,
    resolve_connection_auth,
)
from connectors.runtime.http_delivery import execute_http_ledger_delivery
from connectors.runtime.outbound import OutageAlertReceipt
from delivery_ledger import DeliveryExecutorPort
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    extract_ack_id,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError, ValidationError

DEFAULT_OMS_INCIDENTS_PATH = "/oms/v1/outages"
DEFAULT_OMS_TARGET_SYSTEM = "utility_oms"
OMS_OUTAGES_PATH_CONFIG_KEY = "outages_path"

DEFAULT_OMS_VENDOR_PATHS: Mapping[str, str] = MappingProxyType(
    {
        DEFAULT_OMS_TARGET_SYSTEM: DEFAULT_OMS_INCIDENTS_PATH,
        "oms": DEFAULT_OMS_INCIDENTS_PATH,
        "oms_core": DEFAULT_OMS_INCIDENTS_PATH,
    }
)

_OMS_RESERVED_EXTRA_HEADERS: frozenset[str] = frozenset(
    {
        "proxy-authorization",
        "content-type",
        "idempotency-key",
        "host",
        "content-length",
        "transfer-encoding",
    }
)


class OmsConnectionLookupPort(Protocol):
    """Minimal read port for resolving the active OMS connection from Connections storage."""

    async def list_connections(self) -> tuple[ConnectionSpec, ...]: ...


class OmsTransportPort(Protocol):
    """Vendor-agnostic outbound OMS transport contract consumed by vertical solutions."""

    @property
    def target_system(self) -> str: ...

    async def resolve_active_vendor(self) -> Result[str, DomainError]: ...

    async def post_outage_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]: ...


def resolve_oms_outages_endpoint(
    base_or_full_url: str,
    *,
    incidents_path: str = DEFAULT_OMS_INCIDENTS_PATH,
) -> str:
    """Resolve an OMS connection base URL to its configured outage/incident ingest endpoint."""
    cleaned = validate_endpoint_url_format(base_or_full_url, field_name="endpoint_url").rstrip("/")
    normalized_path = (
        incidents_path.strip()
        if incidents_path.strip().startswith("/")
        else f"/{incidents_path.strip()}"
    )
    if cleaned.endswith(normalized_path):
        return cleaned
    return f"{cleaned}{normalized_path}"


def resolve_oms_connection_endpoint(
    conn: ConnectionSpec,
    *,
    vendor_paths: Mapping[str, str] = DEFAULT_OMS_VENDOR_PATHS,
) -> str:
    """Resolve the full OMS incident ingest URL for a specific ``ConnectionSpec``."""
    raw_override = conn.public_config_json.get(OMS_OUTAGES_PATH_CONFIG_KEY)
    if isinstance(raw_override, str) and raw_override.strip():
        incidents_path = raw_override.strip()
    else:
        incidents_path = vendor_paths.get(conn.vendor.strip().lower(), DEFAULT_OMS_INCIDENTS_PATH)
    return resolve_oms_outages_endpoint(conn.endpoint_url, incidents_path=incidents_path)


class OmsHttpTransport(OmsTransportPort):
    """Low-latency domain-agnostic OMS REST transport with Two-Phase Ledger & OAuth2 rotation."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        target_system: str = DEFAULT_OMS_TARGET_SYSTEM,
        extra_headers: Mapping[str, str] | None = None,
        resolved_auth: ResolvedConnectionAuth | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._http = http_client
        self._delivery = delivery_executor
        self._target_system = target_system.strip().lower() or DEFAULT_OMS_TARGET_SYSTEM
        validated_extra: dict[str, str] = {}
        if extra_headers:
            header_err = validate_reserved_headers(
                extra_headers.items(),
                reserved_names=_OMS_RESERVED_EXTRA_HEADERS,
            )
            if header_err is not None:
                raise ValueError(header_err.message)
            validated_extra = dict(extra_headers)
        self._extra_headers = validated_extra
        self._resolved_auth = resolved_auth
        self._oauth2_tokens = oauth2_token_manager

    @property
    def target_system(self) -> str:
        return self._target_system

    async def resolve_active_vendor(self) -> Result[str, DomainError]:
        return Result.ok(self._target_system)

    def _on_token_rotated(self, rotated: ResolvedConnectionAuth) -> None:
        self._resolved_auth = rotated
        auth_val = rotated.headers.get("Authorization")
        if auth_val:
            self._extra_headers["Authorization"] = auth_val

    async def post_outage_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        headers: dict[str, str] = {
            **self._extra_headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
        }
        outbound_correlation_id = correlation_id or trace_id
        if outbound_correlation_id:
            headers["X-Correlation-Id"] = outbound_correlation_id

        receipt_res = await execute_http_ledger_delivery(
            http_client=self._http,
            delivery_executor=self._delivery,
            endpoint_url=self._endpoint_url,
            headers=headers,
            idempotency_key=idempotency_key,
            target_system=self.target_system,
            entity_type=entity_type,
            entity_id=entity_id,
            record_count=record_count,
            payload_dict=payload,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            error_code_prefix="OMS",
            target_label="OMS",
            extract_ack=lambda resp: extract_ack_id(resp, fallback=f"oms:{entity_id}"),
            contains_pii=False,
            trace_id=trace_id,
            resolved_auth=self._resolved_auth,
            oauth2_token_manager=self._oauth2_tokens,
            on_token_rotated=self._on_token_rotated,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=receipt.delivery_ledger_id,
                idempotency_key=receipt.idempotency_key,
                target_system=self.target_system,
                published_count=record_count,
                external_ack_id=receipt.external_ack_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )


class ConnectionBackedOmsTransport(OmsTransportPort):
    """Resolves the active OMS connection and vendor dynamically before posting payloads."""

    def __init__(
        self,
        *,
        connection_repo: OmsConnectionLookupPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        oms_category: str = "OMS",
        vendor_paths: Mapping[str, str] = DEFAULT_OMS_VENDOR_PATHS,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = True,
        cache_ttl_seconds: float = 5.0,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._oms_category = oms_category.strip().upper()
        self._vendor_paths = vendor_paths
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._cache_ttl_seconds = max(0.0, cache_ttl_seconds)
        self._monotonic = monotonic_clock
        self._cache_lock = asyncio.Lock()
        self._cached_connections: tuple[ConnectionSpec, ...] | None = None
        self._cache_expires_at: float = 0.0
        self._last_resolved_vendor: str = DEFAULT_OMS_TARGET_SYSTEM

    @property
    def target_system(self) -> str:
        return self._last_resolved_vendor

    async def invalidate_cache(self) -> None:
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
            has_active = any(
                c.category == self._oms_category and c.status is ConnectionStatus.ACTIVE
                for c in loaded
            )
            if has_active:
                self._cached_connections = loaded
                self._cache_expires_at = self._monotonic() + self._cache_ttl_seconds
            else:
                self._cached_connections = None
                self._cache_expires_at = 0.0
            return loaded

    async def _resolve_active_connection(self) -> Result[ConnectionSpec, DomainError]:
        all_connections = await self._list_connections_cached()
        active_oms_list = [
            conn
            for conn in all_connections
            if conn.category == self._oms_category and conn.status is ConnectionStatus.ACTIVE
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
        vendor_key = active_oms.vendor.strip().lower() or DEFAULT_OMS_TARGET_SYSTEM
        self._last_resolved_vendor = vendor_key
        return Result.ok(active_oms)

    async def resolve_active_vendor(self) -> Result[str, DomainError]:
        conn_res = await self._resolve_active_connection()
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        return Result.ok(conn.vendor.strip().lower() or DEFAULT_OMS_TARGET_SYSTEM)

    async def post_outage_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        conn_res = await self._resolve_active_connection()
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        active_oms = conn_res.unwrap()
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
            endpoint_url = resolve_oms_connection_endpoint(
                active_oms,
                vendor_paths=self._vendor_paths,
            )
        except ValueError as exc:
            await self.invalidate_cache()
            return Result.fail(
                ValidationError(
                    code="INVALID_OMS_ENDPOINT_URL",
                    message=f"OMS connection '{active_oms.slug}' has an invalid endpoint_url: {exc}",
                    remediation_hint="Configure a valid HTTP(S) base URL on the OMS connection.",
                )
            )
        vendor_key = active_oms.vendor.strip().lower() or DEFAULT_OMS_TARGET_SYSTEM
        delegate = OmsHttpTransport(
            endpoint_url=endpoint_url,
            http_client=self._http,
            delivery_executor=self._delivery,
            target_system=vendor_key,
            extra_headers=resolved_auth.headers,
            resolved_auth=resolved_auth,
            oauth2_token_manager=self._oauth2_tokens,
        )
        pub_res = await delegate.post_outage_payload(
            entity_type=entity_type,
            entity_id=entity_id,
            record_count=record_count,
            payload=payload,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
            correlation_id=correlation_id,
        )
        if pub_res.is_err:
            await self.invalidate_cache()
        return pub_res


__all__ = [
    "DEFAULT_OMS_INCIDENTS_PATH",
    "DEFAULT_OMS_TARGET_SYSTEM",
    "DEFAULT_OMS_VENDOR_PATHS",
    "OMS_OUTAGES_PATH_CONFIG_KEY",
    "ConnectionBackedOmsTransport",
    "OmsConnectionLookupPort",
    "OmsHttpTransport",
    "OmsTransportPort",
    "OutageAlertReceipt",
    "resolve_oms_connection_endpoint",
    "resolve_oms_outages_endpoint",
]
