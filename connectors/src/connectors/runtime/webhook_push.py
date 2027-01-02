"""Multi-vendor industry-agnostic HTTP webhook push transport with DeliveryLedger & OAuth2."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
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
from delivery_ledger import DeliveryExecutorPort
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    extract_ack_id,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError, ValidationError

_RESERVED_EXTRA_HEADERS: frozenset[str] = frozenset(
    {
        "proxy-authorization",
        "content-type",
        "idempotency-key",
        "host",
        "content-length",
        "transfer-encoding",
    }
)


@dataclass(frozen=True)
class WebhookPushReceipt:
    """Receipt from pushing a real-time event or alert batch over HTTP with DeliveryLedger."""

    delivery_ledger_id: str
    idempotency_key: str
    target_system: str
    published_count: int
    external_ack_id: str | None = None
    was_idempotent_replay: bool = False


class WebhookConnectionLookupPort(Protocol):
    """Minimal read port for resolving active connections from Connections storage."""

    async def list_connections(self) -> tuple[ConnectionSpec, ...]: ...


class WebhookPushTransportPort(Protocol):
    """Vendor-agnostic outbound HTTP push transport contract consumed by solutions."""

    @property
    def target_system(self) -> str: ...

    async def resolve_active_vendor(self) -> Result[str, DomainError]: ...

    async def post_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[WebhookPushReceipt, DomainError]: ...


def resolve_webhook_endpoint(
    base_or_full_url: str,
    *,
    default_path: str,
) -> str:
    """Resolve a connection base URL to its configured HTTP push path."""
    cleaned = validate_endpoint_url_format(base_or_full_url, field_name="endpoint_url").rstrip("/")
    normalized_path = (
        default_path.strip() if default_path.strip().startswith("/") else f"/{default_path.strip()}"
    )
    if cleaned.endswith(normalized_path):
        return cleaned
    return f"{cleaned}{normalized_path}"


def resolve_webhook_connection_endpoint(
    conn: ConnectionSpec,
    *,
    default_path: str,
    path_config_key: str = "endpoint_path",
    vendor_paths: Mapping[str, str] = MappingProxyType({}),
) -> str:
    """Resolve the full HTTP push URL for a specific ``ConnectionSpec``."""
    raw_override = conn.public_config_json.get(path_config_key)
    if isinstance(raw_override, str) and raw_override.strip():
        resolved_path = raw_override.strip()
    else:
        resolved_path = vendor_paths.get(conn.vendor.strip().lower(), default_path)
    return resolve_webhook_endpoint(conn.endpoint_url, default_path=resolved_path)


class HttpWebhookPushTransport(WebhookPushTransportPort):
    """Low-latency HTTP push transport with Two-Phase DeliveryLedger & OAuth2 rotation."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        target_system: str,
        error_code_prefix: str = "WEBHOOK",
        target_label: str = "Webhook",
        fallback_ack_prefix: str = "push",
        contains_pii: bool = False,
        extra_headers: Mapping[str, str] | None = None,
        resolved_auth: ResolvedConnectionAuth | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._http = http_client
        self._delivery = delivery_executor
        self._target_system = target_system.strip().lower() or "external"
        self._error_code_prefix = error_code_prefix.strip().upper() or "WEBHOOK"
        self._target_label = target_label.strip() or "Webhook"
        self._fallback_ack_prefix = fallback_ack_prefix.strip().lower() or "push"
        self._contains_pii = contains_pii
        validated_extra: dict[str, str] = {}
        if extra_headers:
            header_err = validate_reserved_headers(
                extra_headers.items(),
                reserved_names=_RESERVED_EXTRA_HEADERS,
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

    async def post_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[WebhookPushReceipt, DomainError]:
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
            error_code_prefix=self._error_code_prefix,
            target_label=self._target_label,
            extract_ack=lambda resp: extract_ack_id(
                resp, fallback=f"{self._fallback_ack_prefix}:{entity_id}"
            ),
            contains_pii=self._contains_pii,
            trace_id=trace_id,
            resolved_auth=self._resolved_auth,
            oauth2_token_manager=self._oauth2_tokens,
            on_token_rotated=self._on_token_rotated,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            WebhookPushReceipt(
                delivery_ledger_id=receipt.delivery_ledger_id,
                idempotency_key=receipt.idempotency_key,
                target_system=self.target_system,
                published_count=record_count,
                external_ack_id=receipt.external_ack_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )


class ConnectionBackedWebhookPushTransport(WebhookPushTransportPort):
    """Resolves the active REST connection and vendor dynamically before pushing payloads."""

    def __init__(
        self,
        *,
        connection_repo: WebhookConnectionLookupPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        connection_category: str,
        default_target_system: str,
        default_path: str,
        path_config_key: str = "endpoint_path",
        vendor_paths: Mapping[str, str] = MappingProxyType({}),
        error_code_prefix: str = "WEBHOOK",
        target_label: str = "Webhook",
        fallback_ack_prefix: str = "push",
        contains_pii: bool = False,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = True,
        cache_ttl_seconds: float = 5.0,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._category = connection_category.strip().upper()
        self._default_target_system = default_target_system.strip().lower() or "external"
        self._default_path = default_path
        self._path_config_key = path_config_key
        self._vendor_paths = vendor_paths
        self._error_code_prefix = error_code_prefix.strip().upper() or "WEBHOOK"
        self._target_label = target_label.strip() or "Webhook"
        self._fallback_ack_prefix = fallback_ack_prefix.strip().lower() or "push"
        self._contains_pii = contains_pii
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._cache_ttl_seconds = max(0.0, cache_ttl_seconds)
        self._monotonic = monotonic_clock
        self._cache_lock = asyncio.Lock()
        self._cached_connections: tuple[ConnectionSpec, ...] | None = None
        self._cache_expires_at: float = 0.0
        self._last_resolved_vendor: str = self._default_target_system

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
                c.category == self._category and c.status is ConnectionStatus.ACTIVE for c in loaded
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
        active_list = [
            conn
            for conn in all_connections
            if conn.category == self._category and conn.status is ConnectionStatus.ACTIVE
        ]
        prefix = self._error_code_prefix
        if not active_list:
            return Result.fail(
                TransientError(
                    code=f"{prefix}_CONNECTION_NOT_CONFIGURED",
                    message=f"No active {self._target_label} connection is configured.",
                    remediation_hint=(
                        f"Create and activate a {self._target_label} connection in Connections "
                        f"(category={self._category}, status=ACTIVE)."
                    ),
                )
            )
        if len(active_list) > 1:
            slugs = ", ".join(sorted(c.slug for c in active_list))
            return Result.fail(
                ConflictError(
                    code=f"AMBIGUOUS_{prefix}_CONNECTIONS",
                    message=(
                        f"Multiple active {self._target_label} connections configured ({slugs}); "
                        "refusing ambiguous outbound delivery."
                    ),
                    remediation_hint=(
                        f"Keep exactly one ACTIVE {self._target_label} connection per cell."
                    ),
                )
            )
        active = active_list[0]
        if active.protocol is not ConnectionProtocol.REST:
            return Result.fail(
                ValidationError(
                    code=f"UNSUPPORTED_{prefix}_PROTOCOL",
                    message=(
                        f"{self._target_label} connection '{active.slug}' uses unsupported "
                        f"protocol '{active.protocol.value}' (expected REST)."
                    ),
                    remediation_hint=(
                        f"Configure the {self._target_label} connection with protocol=REST."
                    ),
                )
            )
        vendor_key = active.vendor.strip().lower() or self._default_target_system
        self._last_resolved_vendor = vendor_key
        return Result.ok(active)

    async def resolve_active_vendor(self) -> Result[str, DomainError]:
        conn_res = await self._resolve_active_connection()
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        return Result.ok(conn.vendor.strip().lower() or self._default_target_system)

    async def post_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[WebhookPushReceipt, DomainError]:
        conn_res = await self._resolve_active_connection()
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        active = conn_res.unwrap()
        auth_res = await resolve_connection_auth(
            connection_id=active.id,
            auth_type=active.auth_type,
            secret_ref=active.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            await self.invalidate_cache()
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()
        try:
            endpoint_url = resolve_webhook_connection_endpoint(
                active,
                default_path=self._default_path,
                path_config_key=self._path_config_key,
                vendor_paths=self._vendor_paths,
            )
        except ValueError as exc:
            await self.invalidate_cache()
            return Result.fail(
                ValidationError(
                    code=f"INVALID_{self._error_code_prefix}_ENDPOINT_URL",
                    message=(
                        f"{self._target_label} connection '{active.slug}' has an invalid "
                        f"endpoint_url: {exc}"
                    ),
                    remediation_hint=(
                        f"Configure a valid HTTP(S) base URL on the {self._target_label} connection."
                    ),
                )
            )
        vendor_key = active.vendor.strip().lower() or self._default_target_system
        delegate = HttpWebhookPushTransport(
            endpoint_url=endpoint_url,
            http_client=self._http,
            delivery_executor=self._delivery,
            target_system=vendor_key,
            error_code_prefix=self._error_code_prefix,
            target_label=self._target_label,
            fallback_ack_prefix=self._fallback_ack_prefix,
            contains_pii=self._contains_pii,
            extra_headers=resolved_auth.headers,
            resolved_auth=resolved_auth,
            oauth2_token_manager=self._oauth2_tokens,
        )
        pub_res = await delegate.post_payload(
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
    "ConnectionBackedWebhookPushTransport",
    "HttpWebhookPushTransport",
    "WebhookConnectionLookupPort",
    "WebhookPushReceipt",
    "WebhookPushTransportPort",
    "resolve_webhook_connection_endpoint",
    "resolve_webhook_endpoint",
]
