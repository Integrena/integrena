"""Declarative activity wiring and OCP vendor HesProfileReaderPort registry for Profile Reads."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from connectors.apps.zonos.entities.profiles import (
    ZonosProfileReadRequest,
    fetch_hesdb_profile,
    fetch_meter_profile,
)
from energy.data.repositories import (
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderObisCatalogRepository,
    DatabaseProviderProfileReadRepository,
)
from energy.domain.models import ProfileCommandDestination
from energy.mappers.zonos.profile_mapper import map_zonos_profile_envelopes
from energy.use_cases.profile_read.activities import ProfileReadActivities
from energy.use_cases.profile_read.ports import HesProfileReaderPort, HesProfileReadResult
from http_client import HttpClientPort
from runtime.worker import RuntimeContext
from seedwork import DomainError, Result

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
            )
        )


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble ProfileReadActivities with OCP vendor HesProfileReaderPort registry."""
    db = context.db_provider
    readers: Mapping[str, HesProfileReaderPort] = MappingProxyType(
        {
            ZONOS_VENDOR_KEY: ZonosProfileReaderAdapter(http_client=context.http_client),
        }
    )
    return (
        ProfileReadActivities(
            ctx=context,
            profile_repo=DatabaseProviderProfileReadRepository(db),
            meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
            meter_hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
            obis_catalog_repo=DatabaseProviderObisCatalogRepository(db),
            readers=readers,
        ),
    )


__all__ = [
    "ZonosProfileReaderAdapter",
    "build_activities",
]
