"""Open-Closed vendor profile reader Strategy Port for HES On-Demand Profile Reads."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from energy.domain.models import CanonicalProfileCapture, ProfileCommandDestination
from seedwork import DomainError, JsonDict, Result


class HesProfileReadOutcomeKind(StrEnum):
    """Discriminates synchronous data return (200) vs async dispatch acceptance (202)."""

    SYNC_DATA = "SYNC_DATA"
    ASYNC_ACCEPTED = "ASYNC_ACCEPTED"


@dataclass(frozen=True)
class HesProfileReadResult:
    """Raw bytes (for Bronze WORM) + either sync canonical captures or async HES job ID."""

    raw_bytes: bytes
    captures: tuple[CanonicalProfileCapture, ...]
    is_partial: bool = False
    outcome_kind: HesProfileReadOutcomeKind = HesProfileReadOutcomeKind.SYNC_DATA
    hes_job_id: str | None = None
    http_status_code: int = 200
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None


class HesProfileReaderPort(Protocol):
    """OCP Strategy Port implemented per HES vendor (ZONOS, Landis+Gyr, Itron, Siemens)."""

    @property
    def vendor_key(self) -> str: ...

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
    ) -> Result[HesProfileReadResult, DomainError]: ...


class HesProfileCallbackMapperPort(Protocol):
    """OCP Strategy Port mapping raw async HES webhook envelopes to canonical captures."""

    @property
    def vendor_key(self) -> str: ...

    def map_callback_envelopes(
        self,
        envelopes: Sequence[JsonDict],
        *,
        start_utc: datetime | None,
        end_utc: datetime | None,
        sentinel_canonical_codes: frozenset[str],
        include_vendor_diagnostic_registers: bool,
    ) -> Result[tuple[CanonicalProfileCapture, ...], DomainError]: ...


__all__ = [
    "HesProfileCallbackMapperPort",
    "HesProfileReadOutcomeKind",
    "HesProfileReadResult",
    "HesProfileReaderPort",
]
