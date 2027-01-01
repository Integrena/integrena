"""OCP vendor HES profile readers & payload mappers bridging Root-2 connectors and Root-3 mappers."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType

from connectors.apps.zonos.entities.profiles import (
    ZonosProfileReadRequest,
    ZonosProfileReadResponseKind,
    fetch_hesdb_profile,
    fetch_meter_profile,
)
from energy.domain.models import (
    CanonicalProfileCapture,
    HesProfilePayloadMapperPort,
    HesProfileReaderPort,
    HesProfileReadOutcomeKind,
    HesProfileReadResult,
    ProfileCommandDestination,
)
from energy.mappers.zonos.profile_mapper import map_zonos_profile_envelopes
from http_client import HttpClientPort
from seedwork import DomainError, JsonDict, Result

ZONOS_VENDOR_KEY = "zonos"


class ZonosProfileReaderAdapter(HesProfileReaderPort):
    """Thin bridge pairing Root-2 ZONOS profile client and Root-3 pure ZONOS mapper."""

    def __init__(self, *, http_client: HttpClientPort) -> None:
        self._http = http_client

    @property
    def vendor_key(self) -> str:
        return ZONOS_VENDOR_KEY

    async def read_profile(
        self,
        *,
        base_url: str,
        destination: ProfileCommandDestination,
        hes_device_id: str,
        profile_obis_canonical: str,
        start_utc: datetime | None,
        end_utc: datetime | None,
        timeout_seconds: float,
        auth_headers: Mapping[str, str] | None,
        sentinel_canonical_codes: frozenset[str],
        include_vendor_diagnostic_registers: bool,
    ) -> Result[HesProfileReadResult, DomainError]:
        wire_req = ZonosProfileReadRequest(
            hes_device_id=hes_device_id,
            profile_obis_canonical=profile_obis_canonical,
            start_utc=start_utc,
            end_utc=end_utc,
            timeout_seconds=timeout_seconds,
            auth_headers=auth_headers,
        )
        fetch_fn = (
            fetch_meter_profile
            if destination is ProfileCommandDestination.METER
            else fetch_hesdb_profile
        )
        wire_res = await fetch_fn(
            base_url=base_url,
            http_client=self._http,
            request=wire_req,
        )
        if wire_res.is_err:
            return Result.fail(wire_res.unwrap_err())
        response = wire_res.unwrap()
        req_audit: JsonDict = {
            "method": "POST",
            "endpointUrl": response.endpoint_url or base_url,
            "body": response.request_payload_json or {},
        }
        resp_audit: JsonDict | None = None
        try:
            decoded_resp: object = json.loads(response.raw_bytes.decode("utf-8"))
            if isinstance(decoded_resp, dict):
                resp_audit = {str(k): v for k, v in decoded_resp.items()}
            elif isinstance(decoded_resp, list):
                resp_audit = {"items": decoded_resp}
        except (UnicodeDecodeError, json.JSONDecodeError):
            resp_audit = None

        if response.response_kind is ZonosProfileReadResponseKind.ASYNC_ACCEPTED:
            return Result.ok(
                HesProfileReadResult(
                    raw_bytes=response.raw_bytes,
                    captures=(),
                    outcome_kind=HesProfileReadOutcomeKind.ASYNC_ACCEPTED,
                    hes_job_id=response.hes_job_id,
                    http_status_code=response.status_code,
                    request_payload_json=req_audit,
                    response_payload_json=resp_audit,
                )
            )
        mapped_res = map_zonos_profile_envelopes(
            response.envelopes,
            start_utc=start_utc,
            end_utc=end_utc,
            sentinel_canonical_codes=sentinel_canonical_codes,
            include_vendor_diagnostic_registers=include_vendor_diagnostic_registers,
        )
        if mapped_res.is_err:
            return Result.fail(mapped_res.unwrap_err())
        return Result.ok(
            HesProfileReadResult(
                raw_bytes=response.raw_bytes,
                captures=mapped_res.unwrap(),
                outcome_kind=HesProfileReadOutcomeKind.SYNC_DATA,
                http_status_code=response.status_code,
                request_payload_json=req_audit,
                response_payload_json=resp_audit,
            )
        )


class ZonosProfilePayloadMapper(HesProfilePayloadMapperPort):
    """OCP mapper translating raw ZONOS profile envelopes to canonical captures."""

    @property
    def vendor_key(self) -> str:
        return ZONOS_VENDOR_KEY

    def map_envelopes(
        self,
        envelopes: Sequence[JsonDict],
        *,
        start_utc: datetime | None,
        end_utc: datetime | None,
        sentinel_canonical_codes: frozenset[str],
        include_vendor_diagnostic_registers: bool,
    ) -> Result[tuple[CanonicalProfileCapture, ...], DomainError]:
        return map_zonos_profile_envelopes(
            envelopes,
            start_utc=start_utc,
            end_utc=end_utc,
            sentinel_canonical_codes=sentinel_canonical_codes,
            include_vendor_diagnostic_registers=include_vendor_diagnostic_registers,
        )


def build_hes_profile_readers(*, http_client: HttpClientPort) -> Mapping[str, HesProfileReaderPort]:
    """Return the immutable OCP registry of vendor HES profile readers."""
    return MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfileReaderAdapter(http_client=http_client)})


def build_hes_profile_payload_mappers() -> Mapping[str, HesProfilePayloadMapperPort]:
    """Return the immutable OCP registry of vendor HES profile payload mappers."""
    return MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfilePayloadMapper()})


__all__ = [
    "ZONOS_VENDOR_KEY",
    "ZonosProfilePayloadMapper",
    "ZonosProfileReaderAdapter",
    "build_hes_profile_payload_mappers",
    "build_hes_profile_readers",
]
