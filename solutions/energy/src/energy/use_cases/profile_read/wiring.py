"""Declarative activity wiring and OCP vendor HesProfileReaderPort registry for Profile Reads."""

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
from energy.data.repositories import (
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderObisCatalogRepository,
    DatabaseProviderProfileReadRepository,
)
from energy.domain.models import CanonicalProfileCapture, ProfileCommandDestination
from energy.mappers.zonos.profile_mapper import map_zonos_profile_envelopes
from energy.use_cases.profile_read.activities import ProfileReadActivities
from energy.use_cases.profile_read.ports import (
    HesProfileCallbackMapperPort,
    HesProfileReaderPort,
    HesProfileReadOutcomeKind,
    HesProfileReadResult,
)
from energy.use_cases.profile_read.response_activities import ProfileReadCallbackActivities
from http_client import HttpClientPort
from runtime.worker import RuntimeContext
from seedwork import DomainError, JsonDict, Result

ZONOS_VENDOR_KEY = "zonos"


class ZonosProfileReaderAdapter(HesProfileReaderPort):
    """ZONOS adapter bridging Root-2 pure read-only connector and Root-3 pure ZONOS mapper."""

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


class ZonosProfileCallbackMapper(HesProfileCallbackMapperPort):
    """OCP async callback mapper translating ZONOS webhook envelopes to canonical captures."""

    @property
    def vendor_key(self) -> str:
        return ZONOS_VENDOR_KEY

    def map_callback_envelopes(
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


def build_callback_mappers() -> Mapping[str, HesProfileCallbackMapperPort]:
    """Return the immutable OCP registry of vendor async profile callback mappers."""
    return MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfileCallbackMapper()})


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble ProfileReadActivities + ProfileReadCallbackActivities with OCP registries."""
    db = context.db_provider
    profile_repo = DatabaseProviderProfileReadRepository(db)
    asset_repo = DatabaseProviderMeterAssetRepository(db)
    obis_repo = DatabaseProviderObisCatalogRepository(db)
    readers: Mapping[str, HesProfileReaderPort] = MappingProxyType(
        {
            ZONOS_VENDOR_KEY: ZonosProfileReaderAdapter(http_client=context.http_client),
        }
    )
    callback_mappers = build_callback_mappers()
    return (
        ProfileReadActivities(
            ctx=context,
            profile_repo=profile_repo,
            meter_asset_repo=asset_repo,
            meter_hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
            obis_catalog_repo=obis_repo,
            readers=readers,
        ),
        ProfileReadCallbackActivities(
            ctx=context,
            profile_repo=profile_repo,
            meter_asset_repo=asset_repo,
            obis_catalog_repo=obis_repo,
            callback_mappers=callback_mappers,
        ),
    )


__all__ = [
    "ZonosProfileCallbackMapper",
    "ZonosProfileReaderAdapter",
    "build_activities",
    "build_callback_mappers",
]
