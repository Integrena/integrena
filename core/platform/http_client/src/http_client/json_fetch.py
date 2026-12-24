"""Read-only outbound JSON HTTP fetch helper with bounded timeout and strict status/JSON checks."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass

from http_client.ports import HttpClientPort
from http_client.response_parsing import (
    build_http_status_failure,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    TransientError,
    UpstreamFailureError,
)


@dataclass(frozen=True)
class HttpJsonFetchReceipt:
    """Immutable response receipt for a read-only outbound JSON HTTP request."""

    status_code: int
    raw_bytes: bytes
    parsed_json: JsonValue


async def execute_json_fetch(
    *,
    http_client: HttpClientPort,
    method: str,
    endpoint_url: str,
    target_label: str,
    error_code_prefix: str,
    json_body: JsonDict | None = None,
    auth_headers: Mapping[str, str] | None = None,
    extra_headers: Mapping[str, str] | None = None,
    params: Mapping[str, str] | None = None,
    timeout_seconds: float | None = None,
) -> Result[HttpJsonFetchReceipt, DomainError]:
    """Execute a read-only outbound JSON HTTP call with bounded timeout and JSON array/object parsing."""
    validated_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
    merged_headers: dict[str, str] = {"Accept": "application/json"}
    if extra_headers:
        header_err = validate_reserved_headers(extra_headers.items())
        if header_err is not None:
            return Result.fail(header_err)
        merged_headers.update(extra_headers)
    if auth_headers:
        merged_headers.update(auth_headers)

    coro = http_client.request(
        method,
        validated_url,
        headers=merged_headers,
        json_body=json_body,
        params=params,
    )
    try:
        if timeout_seconds is not None:
            response_res = await asyncio.wait_for(coro, timeout=timeout_seconds)
        else:
            response_res = await coro
    except TimeoutError:
        return Result.fail(
            TransientError(
                code=f"{error_code_prefix}_TIMEOUT",
                message=f"{target_label} request timed out after {timeout_seconds}s.",
                remediation_hint="Retry the request or verify upstream responsiveness.",
            )
        )

    if response_res.is_err:
        return Result.fail(response_res.unwrap_err())

    snapshot = response_res.unwrap()
    if not is_success_http_status(snapshot.status_code):
        failure = build_http_status_failure(
            error_code_prefix=error_code_prefix,
            target_label=target_label,
            snapshot=snapshot,
            resp_json=try_parse_json_dict(snapshot.body_bytes),
        )
        return Result.fail(failure.error)

    try:
        parsed_raw: JsonValue = json.loads(snapshot.body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        return Result.fail(
            UpstreamFailureError(
                code=f"{error_code_prefix}_INVALID_JSON",
                message=f"{target_label} returned invalid UTF-8 JSON: {exc}",
                remediation_hint="Inspect upstream response payload and content encoding.",
            )
        )

    return Result.ok(
        HttpJsonFetchReceipt(
            status_code=snapshot.status_code,
            raw_bytes=snapshot.body_bytes,
            parsed_json=parsed_raw,
        )
    )


__all__ = [
    "HttpJsonFetchReceipt",
    "execute_json_fetch",
]
