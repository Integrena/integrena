"""Reusable strict external-contract JSON body parser (avoids FastAPI 422 leaks)."""

from __future__ import annotations

import json
from enum import StrEnum

from fastapi import Request

from seedwork import DomainError, JsonDict, PayloadTooLargeError, Result, ValidationError

DEFAULT_MAX_JSON_BODY_BYTES = 10 * 1024 * 1024


class JsonBodyParseErrorCode(StrEnum):
    """Typed error codes returned by ``read_json_object_body``."""

    INVALID_REQUEST_BODY = "INVALID_REQUEST_BODY"
    REQUEST_BODY_TOO_LARGE = "REQUEST_BODY_TOO_LARGE"


async def read_json_object_body(
    request: Request,
    *,
    max_bytes: int = DEFAULT_MAX_JSON_BODY_BYTES,
    invalid_json_code: str = JsonBodyParseErrorCode.INVALID_REQUEST_BODY.value,
    payload_too_large_code: str = JsonBodyParseErrorCode.REQUEST_BODY_TOO_LARGE.value,
) -> Result[JsonDict, DomainError]:
    """Read and parse a bounded JSON object request body into ``Result[JsonDict, DomainError]``.

    Designed for B2B / external-spec ingress routes that must return custom ``400`` / ``413``
    wire envelopes rather than FastAPI's default ``422 {detail: [...]}`` Pydantic response.
    """
    if isinstance(max_bytes, bool) or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer.")
    chunks: list[bytes] = []
    total_bytes = 0
    async for chunk in request.stream():
        if not chunk:
            continue
        total_bytes += len(chunk)
        if total_bytes > max_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code=payload_too_large_code,
                    message=f"Request body exceeds maximum allowed size of {max_bytes} bytes.",
                    remediation_hint="Reduce or split the request payload before retrying.",
                )
            )
        chunks.append(chunk)
    raw = b"".join(chunks)
    if not raw.strip():
        return Result.fail(
            ValidationError(
                code=invalid_json_code,
                message="Request body must be a non-empty JSON object.",
                remediation_hint="Send a valid UTF-8 JSON object payload.",
            )
        )
    try:
        parsed: object = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return Result.fail(
            ValidationError(
                code=invalid_json_code,
                message="Request body is not valid UTF-8 JSON.",
                remediation_hint="Verify JSON syntax and UTF-8 encoding before retrying.",
            )
        )
    if not isinstance(parsed, dict):
        return Result.fail(
            ValidationError(
                code=invalid_json_code,
                message="Request body must be a JSON object.",
                remediation_hint="Send a JSON object rather than an array or primitive value.",
            )
        )
    return Result.ok({str(k): v for k, v in parsed.items()})


__all__ = [
    "DEFAULT_MAX_JSON_BODY_BYTES",
    "JsonBodyParseErrorCode",
    "read_json_object_body",
]
