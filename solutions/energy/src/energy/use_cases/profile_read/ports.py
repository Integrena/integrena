"""Open-Closed vendor profile reader Strategy Port for HES On-Demand Profile Reads."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from energy.domain.models import CanonicalProfileCapture, ProfileCommandDestination
from seedwork import DomainError, Result


@dataclass(frozen=True)
class HesProfileReadResult:
    """Raw bytes (for Bronze WORM) + normalized canonical captures returned by one vendor adapter."""

    raw_bytes: bytes
    captures: tuple[CanonicalProfileCapture, ...]
    is_partial: bool = False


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


__all__ = [
    "HesProfileReadResult",
    "HesProfileReaderPort",
]
