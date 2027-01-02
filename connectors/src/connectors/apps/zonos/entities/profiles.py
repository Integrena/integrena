"""Pure read-only ZONOS HESDB and live-meter profile read client (HTTP 200 data & 202 Sync ACK)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from connectors.runtime.rest_query import (
    RestWireQueryClientPort,
    WireQueryRequest,
    WireQueryResponse,
    WireQueryResponseKind,
)
from http_client import HttpClientPort, execute_json_fetch
from http_client.response_parsing import validate_endpoint_url_format
from seedwork import DomainError, JsonDict, JsonValue, Result, UpstreamFailureError

ZONOS_VENDOR_KEY = "zonos"
ZONOS_DESTINATION_HESDB = "HESDB"
ZONOS_DESTINATION_METER = "METER"
ZONOS_HESDB_PROFILE_READ_PATH = "/api/dbread/profiles/read"
ZONOS_METER_PROFILE_READ_PATH = "/api/meter/profiles/read"
_ZONOS_ERROR_PREFIX = "ZONOS_PROFILE_READ"
_ASYNC_ACK_STATUS_CODE = 202
_JOB_ID_KEYS: tuple[str, ...] = ("hesJobId", "jobId", "correlationId")


class ZonosProfileReadResponseKind(StrEnum):
    """Discriminated wire outcome returned by ZONOS profile read endpoints."""

    SYNC_DATA = "SYNC_DATA"
    ASYNC_ACCEPTED = "ASYNC_ACCEPTED"


@dataclass(frozen=True)
class ZonosProfileReadRequest:
    """Wire parameters for one ZONOS HESDB or live-meter profile read."""

    hes_device_id: str
    profile_obis_canonical: str
    start_utc: datetime | None = None
    end_utc: datetime | None = None
    timeout_seconds: float = 30.0
    auth_headers: Mapping[str, str] | None = None


@dataclass(frozen=True)
class ZonosProfileReadResponse:
    """Raw bytes (for Bronze WORM) plus either sync JSON array envelopes or async 202 job ID."""

    status_code: int
    raw_bytes: bytes
    envelopes: tuple[JsonDict, ...]
    response_kind: ZonosProfileReadResponseKind = ZonosProfileReadResponseKind.SYNC_DATA
    hes_job_id: str | None = None
    endpoint_url: str | None = None
    request_payload_json: JsonDict | None = None


def _build_request_body(request: ZonosProfileReadRequest) -> JsonDict:
    body: JsonDict = {
        "deviceId": request.hes_device_id.strip(),
        "profileObis": request.profile_obis_canonical.strip(),
    }
    if request.start_utc is not None:
        body["fromUtc"] = request.start_utc.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if request.end_utc is not None:
        body["toUtc"] = request.end_utc.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return body


def _validate_zonos_envelopes(parsed: JsonValue) -> Result[tuple[JsonDict, ...], DomainError]:
    if not isinstance(parsed, list):
        return Result.fail(
            UpstreamFailureError(
                code=f"{_ZONOS_ERROR_PREFIX}_INVALID_ENVELOPE",
                message="ZONOS profile response must be a top-level JSON array.",
                remediation_hint="Inspect ZONOS API version and Bronze raw response payload.",
            )
        )
    envelopes: list[JsonDict] = []
    for idx, item in enumerate(parsed):
        if not isinstance(item, dict):
            return Result.fail(
                UpstreamFailureError(
                    code=f"{_ZONOS_ERROR_PREFIX}_INVALID_ENVELOPE",
                    message=f"ZONOS profile response element {idx} is not a JSON object.",
                    remediation_hint="Inspect ZONOS Bronze raw response payload.",
                )
            )
        envelopes.append({str(k): v for k, v in item.items()})
    return Result.ok(tuple(envelopes))


def _parse_async_ack_job_id(parsed: JsonValue) -> Result[str, DomainError]:
    if not isinstance(parsed, dict):
        return Result.fail(
            UpstreamFailureError(
                code=f"{_ZONOS_ERROR_PREFIX}_INVALID_ACK",
                message="ZONOS HTTP 202 async ACK must be a JSON object containing hesJobId.",
                remediation_hint="Inspect ZONOS 202 Sync ACK payload in Bronze raw audit.",
            )
        )
    for key in _JOB_ID_KEYS:
        raw_val = parsed.get(key)
        if isinstance(raw_val, str) and raw_val.strip():
            return Result.ok(raw_val.strip())
    return Result.fail(
        UpstreamFailureError(
            code=f"{_ZONOS_ERROR_PREFIX}_INVALID_ACK",
            message="ZONOS HTTP 202 async ACK is missing a non-blank hesJobId/jobId.",
            remediation_hint="Ensure ZONOS returns hesJobId in its 202 Accepted response.",
        )
    )


async def _fetch_zonos_profile(
    *,
    base_url: str,
    path: str,
    target_label: str,
    http_client: HttpClientPort,
    request: ZonosProfileReadRequest,
) -> Result[ZonosProfileReadResponse, DomainError]:
    clean_base = validate_endpoint_url_format(base_url, field_name="base_url")
    endpoint_url = f"{clean_base}{path}"
    req_body = _build_request_body(request)
    fetch_res = await execute_json_fetch(
        http_client=http_client,
        method="POST",
        endpoint_url=endpoint_url,
        target_label=target_label,
        error_code_prefix=_ZONOS_ERROR_PREFIX,
        json_body=req_body,
        auth_headers=request.auth_headers,
        timeout_seconds=request.timeout_seconds,
    )
    if fetch_res.is_err:
        return Result.fail(fetch_res.unwrap_err())
    receipt = fetch_res.unwrap()
    if receipt.status_code == _ASYNC_ACK_STATUS_CODE:
        job_res = _parse_async_ack_job_id(receipt.parsed_json)
        if job_res.is_err:
            return Result.fail(job_res.unwrap_err())
        return Result.ok(
            ZonosProfileReadResponse(
                status_code=receipt.status_code,
                raw_bytes=receipt.raw_bytes,
                envelopes=(),
                response_kind=ZonosProfileReadResponseKind.ASYNC_ACCEPTED,
                hes_job_id=job_res.unwrap(),
                endpoint_url=endpoint_url,
                request_payload_json=req_body,
            )
        )
    env_res = _validate_zonos_envelopes(receipt.parsed_json)
    if env_res.is_err:
        return Result.fail(env_res.unwrap_err())
    return Result.ok(
        ZonosProfileReadResponse(
            status_code=receipt.status_code,
            raw_bytes=receipt.raw_bytes,
            envelopes=env_res.unwrap(),
            response_kind=ZonosProfileReadResponseKind.SYNC_DATA,
            hes_job_id=None,
            endpoint_url=endpoint_url,
            request_payload_json=req_body,
        )
    )


async def fetch_hesdb_profile(
    *,
    base_url: str,
    http_client: HttpClientPort,
    request: ZonosProfileReadRequest,
) -> Result[ZonosProfileReadResponse, DomainError]:
    """Retrieve stored profile captures from ZONOS HESDB (``POST /api/dbread/profiles/read``)."""
    return await _fetch_zonos_profile(
        base_url=base_url,
        path=ZONOS_HESDB_PROFILE_READ_PATH,
        target_label="ZONOS HESDB profile read",
        http_client=http_client,
        request=request,
    )


async def fetch_meter_profile(
    *,
    base_url: str,
    http_client: HttpClientPort,
    request: ZonosProfileReadRequest,
) -> Result[ZonosProfileReadResponse, DomainError]:
    """Poll a physical meter live through ZONOS HES (``POST /api/meter/profiles/read``)."""
    return await _fetch_zonos_profile(
        base_url=base_url,
        path=ZONOS_METER_PROFILE_READ_PATH,
        target_label="ZONOS Meter profile read",
        http_client=http_client,
        request=request,
    )


def _decode_audit_response_json(raw_bytes: bytes) -> JsonDict | None:
    try:
        decoded_resp: object = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(decoded_resp, dict):
            return {str(k): v for k, v in decoded_resp.items()}
        if isinstance(decoded_resp, list):
            return {"items": decoded_resp}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return None


class ZonosProfileClient(RestWireQueryClientPort):
    """Root-2 ZONOS HESDB / live-meter profile wire client (zero vertical domain models)."""

    def __init__(self, *, http_client: HttpClientPort) -> None:
        self._http = http_client

    @property
    def vendor_key(self) -> str:
        return ZONOS_VENDOR_KEY

    async def execute_query(
        self,
        *,
        base_url: str,
        request: WireQueryRequest,
    ) -> Result[WireQueryResponse, DomainError]:
        zonos_req = ZonosProfileReadRequest(
            hes_device_id=request.target_id,
            profile_obis_canonical=request.resource_code,
            start_utc=request.start_utc,
            end_utc=request.end_utc,
            timeout_seconds=request.timeout_seconds,
            auth_headers=request.auth_headers,
        )
        fetch_fn = (
            fetch_meter_profile
            if request.destination.strip().upper() == ZONOS_DESTINATION_METER
            else fetch_hesdb_profile
        )
        wire_res = await fetch_fn(base_url=base_url, http_client=self._http, request=zonos_req)
        if wire_res.is_err:
            return Result.fail(wire_res.unwrap_err())
        response = wire_res.unwrap()
        req_audit: JsonDict = {
            "method": "POST",
            "endpointUrl": response.endpoint_url or base_url,
            "body": response.request_payload_json or {},
        }
        resp_audit = _decode_audit_response_json(response.raw_bytes)
        if response.response_kind is ZonosProfileReadResponseKind.ASYNC_ACCEPTED:
            return Result.ok(
                WireQueryResponse(
                    raw_bytes=response.raw_bytes,
                    records=(),
                    response_kind=WireQueryResponseKind.ASYNC_ACCEPTED,
                    async_job_id=response.hes_job_id,
                    http_status_code=response.status_code,
                    request_payload_json=req_audit,
                    response_payload_json=resp_audit,
                )
            )
        return Result.ok(
            WireQueryResponse(
                raw_bytes=response.raw_bytes,
                records=response.envelopes,
                response_kind=WireQueryResponseKind.SYNC_DATA,
                http_status_code=response.status_code,
                request_payload_json=req_audit,
                response_payload_json=resp_audit,
            )
        )


__all__ = [
    "ZONOS_DESTINATION_HESDB",
    "ZONOS_DESTINATION_METER",
    "ZONOS_HESDB_PROFILE_READ_PATH",
    "ZONOS_METER_PROFILE_READ_PATH",
    "ZONOS_VENDOR_KEY",
    "ZonosProfileClient",
    "ZonosProfileReadRequest",
    "ZonosProfileReadResponse",
    "ZonosProfileReadResponseKind",
    "fetch_hesdb_profile",
    "fetch_meter_profile",
]
