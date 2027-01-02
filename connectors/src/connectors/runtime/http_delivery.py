"""Unified idempotent HTTP + OAuth2 401 rotation + SSRF origin + DeliveryLedger helpers."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from urllib.parse import urlparse

import structlog

from connections import ResolvedConnectionAuth
from connectors.runtime.outbound import to_delivery_failure
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    build_http_status_failure,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
)
from seedwork import DomainError, JsonDict, Result, utc_now

logger = structlog.get_logger(__name__)


def encode_json_bytes(payload: JsonDict) -> bytes:
    """Serialize a canonical JSON object deterministically as UTF-8 bytes."""
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def sanitize_header_value(value: str, *, max_len: int = 128) -> str:
    """Strip non-printable ASCII characters and clamp length for HTTP headers."""
    cleaned = "".join(ch for ch in value if 32 <= ord(ch) < 127).strip()
    return cleaned[:max_len]


def normalized_origin(url: str) -> tuple[str, str, int] | None:
    """Return normalized ``(scheme, host, port)`` for an http(s) URL without embedded creds."""
    stripped = url.strip()
    if not stripped or any(ord(ch) < 32 or ord(ch) == 127 or ch == "\\" for ch in stripped):
        return None
    parsed = urlparse(stripped)
    if parsed.username is not None or parsed.password is not None:
        return None
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme not in ("http", "https") or not host:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port is None:
        port = 443 if scheme == "https" else 80
    return (scheme, host, port)


async def execute_http_ledger_delivery(
    *,
    http_client: HttpClientPort,
    delivery_executor: DeliveryExecutorPort,
    endpoint_url: str,
    headers: Mapping[str, str],
    idempotency_key: str,
    target_system: str,
    entity_type: str,
    entity_id: str,
    record_count: int,
    payload_dict: JsonDict,
    payload_bytes: bytes,
    correlation_id: str | None,
    error_code_prefix: str,
    target_label: str,
    extract_ack: Callable[[JsonDict], str],
    contains_pii: bool = True,
    trace_id: str | None = None,
    resolved_auth: ResolvedConnectionAuth | None = None,
    oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    on_token_rotated: Callable[[ResolvedConnectionAuth], None] | None = None,
) -> Result[DeliveryReceipt, DomainError]:
    """Execute one idempotent HTTP POST backed by DeliveryExecutorPort with OAuth2 401 rotation."""
    active_auth = resolved_auth

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        nonlocal active_auth
        req_headers = dict(headers)
        resp_res = await http_client.request(
            "POST",
            endpoint_url,
            headers=req_headers,
            content=payload_bytes,
        )
        if resp_res.is_err:
            err = resp_res.unwrap_err()
            return Result.fail(
                DeliveryTransportFailure(
                    error=err,
                    is_retryable=is_retryable_transport_error(err),
                )
            )
        snap = resp_res.unwrap()
        if (
            snap.status_code == 401
            and active_auth is not None
            and active_auth.oauth2_config is not None
            and active_auth.access_token is not None
            and oauth2_token_manager is not None
        ):
            rot_res = await oauth2_token_manager.refresh_if_unchanged(
                active_auth.oauth2_config,
                stale_access_token=active_auth.access_token,
            )
            if rot_res.is_err:
                rot_err = rot_res.unwrap_err()
                logger.error(
                    "connector_oauth2_token_rotation_failed",
                    target_system=target_system,
                    connection_id=active_auth.oauth2_config.connection_id,
                    error_code=rot_err.code,
                    error=rot_err.message,
                )
                return Result.fail(
                    DeliveryTransportFailure(
                        error=rot_err,
                        is_retryable=is_retryable_transport_error(rot_err),
                    )
                )
            rotated = rot_res.unwrap()
            new_auth_header = f"{rotated.token_type} {rotated.access_token}"
            req_headers["Authorization"] = new_auth_header
            active_auth = ResolvedConnectionAuth(
                headers={**active_auth.headers, "Authorization": new_auth_header},
                oauth2_config=active_auth.oauth2_config,
                access_token=rotated.access_token,
            )
            if on_token_rotated is not None:
                on_token_rotated(active_auth)
            retry_res = await http_client.request(
                "POST",
                endpoint_url,
                headers=req_headers,
                content=payload_bytes,
            )
            if retry_res.is_err:
                err = retry_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = retry_res.unwrap()

        resp_json = try_parse_json_dict(snap.body_bytes)
        if not is_success_http_status(snap.status_code):
            failure = build_http_status_failure(
                error_code_prefix=error_code_prefix,
                target_label=target_label,
                snapshot=snap,
                resp_json=resp_json,
            )
            return Result.fail(to_delivery_failure(failure))
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=snap.status_code,
                external_ack_id=extract_ack(resp_json),
                response_payload_json=resp_json,
            )
        )

    return await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=idempotency_key,
            target_system=target_system,
            transport=DeliveryTransport.REST,
            entity_type=entity_type,
            entity_id=entity_id,
            contains_pii=contains_pii,
            trace_id=trace_id,
            correlation_id=correlation_id,
            record_count=record_count,
            payload_bytes=payload_bytes,
            request_payload_json=payload_dict,
            payload_extension="json",
        ),
        _send,
    )


__all__ = [
    "encode_json_bytes",
    "execute_http_ledger_delivery",
    "normalized_origin",
    "sanitize_header_value",
    "utc_now",
]
