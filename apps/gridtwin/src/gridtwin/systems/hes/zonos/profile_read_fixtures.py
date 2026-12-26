"""Pure OCP synthetic register and capture generators for ZONOS on-demand profile reads."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import MappingProxyType

from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    PROFILE_READ_CATALOG,
    ProfileCommandDestination,
    ProfileReadName,
)
from seedwork import JsonDict, JsonValue

_RegisterBuilder = Callable[[Decimal, str], list[JsonValue]]


@dataclass(frozen=True)
class ProfileFixtureSpec:
    """Declarative OCP strategy describing capture cadence and register generator for a profile."""

    step: timedelta | None
    max_points: int
    build_registers: _RegisterBuilder


def iso_z(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _device_seed(device_id: str) -> int:
    return sum(ord(ch) for ch in device_id) % 50


def _instantaneous_registers(base_kwh: Decimal, ts_str: str) -> list[JsonValue]:
    return [
        {
            "registerId": "1-0:1.8.0*255",
            "value": str(base_kwh),
            "unit": "kWh",
            "measuredAt": ts_str,
        },
        {"registerId": "1-0:32.7.0*255", "value": "230.4", "unit": "V", "measuredAt": ts_str},
        {"registerId": "1-0:31.7.0*255", "value": "12.8", "unit": "A", "measuredAt": ts_str},
        {"registerId": "1-0:13.7.0*255", "value": "0.97", "unit": "1", "measuredAt": ts_str},
        {"registerId": "1-0:14.7.0*255", "value": "50.01", "unit": "Hz", "measuredAt": ts_str},
        {
            "registerId": DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
            "value": "0",
            "unit": "1",
            "measuredAt": ts_str,
        },
    ]


def _billing_registers(base_kwh: Decimal, ts_str: str) -> list[JsonValue]:
    kvah = (base_kwh * Decimal("1.04")).quantize(Decimal("0.001"))
    return [
        {
            "registerId": "1-0:1.8.0*255",
            "value": str(base_kwh),
            "unit": "kWh",
            "measuredAt": ts_str,
        },
        {"registerId": "1-0:1.8.1*255", "value": "420.500", "unit": "kWh", "measuredAt": ts_str},
        {"registerId": "1-0:1.8.2*255", "value": "310.250", "unit": "kWh", "measuredAt": ts_str},
        {"registerId": "1-0:9.8.0*255", "value": str(kvah), "unit": "kVAh", "measuredAt": ts_str},
        {"registerId": "1-0:1.6.0*255", "value": "19.450", "unit": "kW", "measuredAt": ts_str},
        {"registerId": "1-0:9.6.0*255", "value": "20.300", "unit": "kVA", "measuredAt": ts_str},
    ]


def _daily_load_registers(base_kwh: Decimal, ts_str: str) -> list[JsonValue]:
    kvah = (base_kwh * Decimal("1.03")).quantize(Decimal("0.001"))
    return [
        {
            "registerId": "1-0:1.8.0*255",
            "value": str(base_kwh),
            "unit": "kWh",
            "measuredAt": ts_str,
        },
        {"registerId": "1-0:9.8.0*255", "value": str(kvah), "unit": "kVAh", "measuredAt": ts_str},
    ]


def _delta_load_registers(base_kwh: Decimal, ts_str: str) -> list[JsonValue]:
    return [
        {
            "registerId": "1-0:1.8.0*255",
            "value": str(base_kwh),
            "unit": "kWh",
            "measuredAt": ts_str,
        },
        {"registerId": "1-0:1.6.0*255", "value": "4.250", "unit": "kW", "measuredAt": ts_str},
    ]


_DEFAULT_FIXTURE_SPEC = ProfileFixtureSpec(
    step=timedelta(minutes=15),
    max_points=8,
    build_registers=_delta_load_registers,
)

PROFILE_FIXTURE_REGISTRY: MappingProxyType[str, ProfileFixtureSpec] = MappingProxyType(
    {
        PROFILE_READ_CATALOG[
            (ProfileReadName.INSTANTANEOUS_PROFILE, ProfileCommandDestination.HESDB)
        ].profile_obis_canonical: ProfileFixtureSpec(
            step=None,
            max_points=1,
            build_registers=_instantaneous_registers,
        ),
        PROFILE_READ_CATALOG[
            (ProfileReadName.BILLING_PROFILE, ProfileCommandDestination.HESDB)
        ].profile_obis_canonical: ProfileFixtureSpec(
            step=None,
            max_points=1,
            build_registers=_billing_registers,
        ),
        PROFILE_READ_CATALOG[
            (ProfileReadName.DAILY_LOAD_PROFILE, ProfileCommandDestination.HESDB)
        ].profile_obis_canonical: ProfileFixtureSpec(
            step=timedelta(days=1),
            max_points=7,
            build_registers=_daily_load_registers,
        ),
        PROFILE_READ_CATALOG[
            (ProfileReadName.DELTA_LOAD_PROFILE, ProfileCommandDestination.HESDB)
        ].profile_obis_canonical: _DEFAULT_FIXTURE_SPEC,
    }
)


def _capture_timestamps(
    spec: ProfileFixtureSpec,
    *,
    from_utc: datetime | None,
    to_utc: datetime | None,
    now_utc: datetime,
) -> list[datetime]:
    if from_utc is None or to_utc is None:
        return [now_utc.astimezone(UTC).replace(microsecond=0)]
    start = from_utc.astimezone(UTC)
    end = to_utc.astimezone(UTC)
    if end <= start:
        return []
    if spec.step is None:
        return [start]

    points: list[datetime] = []
    cursor = start
    while cursor < end and len(points) < spec.max_points:
        points.append(cursor)
        cursor += spec.step
    return points


def build_zonos_profile_captures(
    *,
    profile_obis_canonical: str,
    device_id: str,
    from_utc: datetime | None,
    to_utc: datetime | None,
    now_utc: datetime,
) -> list[JsonDict]:
    """Generate deterministic ZONOS capture envelopes for a canonical profile OBIS code."""
    spec = PROFILE_FIXTURE_REGISTRY.get(profile_obis_canonical, _DEFAULT_FIXTURE_SPEC)
    seed = _device_seed(device_id)
    timestamps = _capture_timestamps(spec, from_utc=from_utc, to_utc=to_utc, now_utc=now_utc)
    captures: list[JsonDict] = []
    for idx, cap_ts in enumerate(timestamps):
        base_kwh = (Decimal("1200.000") + Decimal(seed * 10 + idx * 2)).quantize(Decimal("0.001"))
        captures.append(
            {
                "tags": {"meterSerial": device_id},
                "capturedAt": iso_z(cap_ts),
                "profileObis": profile_obis_canonical,
                "meteredValues": spec.build_registers(base_kwh, iso_z(cap_ts)),
            }
        )
    return captures


__all__ = ["PROFILE_FIXTURE_REGISTRY", "ProfileFixtureSpec", "build_zonos_profile_captures"]
