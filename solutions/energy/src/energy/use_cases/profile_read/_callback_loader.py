"""Claim-Check callback payload loader and field extractor for async HES profile responses."""

from __future__ import annotations

import json
from dataclasses import dataclass

from energy.use_cases.profile_read.contracts import ProcessProfileReadCallbackInput
from runtime.worker import RuntimeContext
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError

_JOB_ID_KEYS: tuple[str, ...] = ("hesJobId", "jobId", "correlationId")
_ENVELOPE_KEYS: tuple[str, ...] = ("envelopes", "data", "profiles")


@dataclass(frozen=True, slots=True)
class ParsedProfileCallback:
    """Extracted correlation metadata and raw vendor envelopes from an async HES webhook."""

    hes_job_id: str | None
    vendor: str | None
    envelopes: tuple[JsonDict, ...]
    error_message: str | None
    bronze_uri: str | None


def extract_callback_fields(
    payload_obj: JsonValue,
    *,
    fallback_vendor: str | None,
    bronze_uri: str | None,
) -> Result[ParsedProfileCallback, DomainError]:
    """Validate and extract vendor, job ID, error, and envelopes from decoded JSON."""
    if not isinstance(payload_obj, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_CALLBACK_PAYLOAD",
                message="Async HES profile callback payload must be a JSON object.",
                remediation_hint="Inspect Bronze raw webhook body for malformed JSON.",
            )
        )
    hes_job_id: str | None = None
    for key in _JOB_ID_KEYS:
        val = payload_obj.get(key)
        if isinstance(val, str) and val.strip():
            hes_job_id = val.strip()
            break

    raw_vendor = payload_obj.get("vendor")
    vendor: str | None = (
        raw_vendor.strip().lower()
        if isinstance(raw_vendor, str) and raw_vendor.strip()
        else (
            fallback_vendor.strip().lower() if fallback_vendor and fallback_vendor.strip() else None
        )
    )
    raw_err = payload_obj.get("errorMessage") or payload_obj.get("error")
    err_msg = raw_err.strip() if isinstance(raw_err, str) and raw_err.strip() else None

    envelopes: list[JsonDict] = []
    for key in _ENVELOPE_KEYS:
        raw_list = payload_obj.get(key)
        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, dict):
                    envelopes.append({str(k): v for k, v in item.items()})
            break

    return Result.ok(
        ParsedProfileCallback(
            hes_job_id=hes_job_id,
            vendor=vendor,
            envelopes=tuple(envelopes),
            error_message=err_msg,
            bronze_uri=bronze_uri,
        )
    )


async def load_and_parse_callback(
    ctx: RuntimeContext,
    payload: ProcessProfileReadCallbackInput,
) -> Result[ParsedProfileCallback, DomainError]:
    """Resolve webhook JSON from RawEventAudit or Bronze WORM without assuming a vendor."""
    cb = payload.callback
    fallback_vendor: str | None = None
    bronze_uri = cb.bronze_uri
    parsed_json: JsonValue | None = None

    if cb.connection_id and ctx.connection_repo is not None:
        conn = await ctx.connection_repo.get_by_id(cb.connection_id)
        if conn is not None and conn.vendor.strip():
            fallback_vendor = conn.vendor.strip().lower()

    if ctx.raw_event_repo is not None:
        raw = await ctx.raw_event_repo.get_by_id(cb.raw_event_id)
        if raw is not None:
            if fallback_vendor is None and raw.source_system.strip():
                fallback_vendor = raw.source_system.strip().lower()
            if bronze_uri is None:
                bronze_uri = raw.bronze_uri
            if raw.request_payload_json is not None:
                parsed_json = raw.request_payload_json

    if parsed_json is None and bronze_uri is not None and ctx.object_storage is not None:
        bytes_res = await ctx.object_storage.get_bytes(bronze_uri)
        if bytes_res.is_err:
            return Result.fail(bytes_res.unwrap_err())
        try:
            parsed_json = json.loads(bytes_res.unwrap().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALLBACK_PAYLOAD",
                    message=f"Bronze async callback payload is not valid UTF-8 JSON: {exc}",
                    remediation_hint="Inspect the raw Bronze object for the failing callback.",
                )
            )

    return extract_callback_fields(
        parsed_json,
        fallback_vendor=fallback_vendor,
        bronze_uri=bronze_uri,
    )


__all__ = [
    "ParsedProfileCallback",
    "extract_callback_fields",
    "load_and_parse_callback",
]
