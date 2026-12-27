"""Deterministic diurnal, seasonal, solar, EV, and DST-aware load profiles by premise class."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from types import MappingProxyType
from zoneinfo import ZoneInfo

from gridtwin.domain.assets import MeterDynamicState, PremiseClass
from gridtwin.domain.payload_spec import iter_local_dst_day_timestamps
from gridtwin.domain.telemetry import WeatherPoint

_ClassCurveFn = Callable[[float, bool, WeatherPoint, MeterDynamicState], float]


def _residential_kw(
    local_hour: float,
    is_weekend: bool,
    weather: WeatherPoint,
    meter: MeterDynamicState,
) -> float:
    morning_peak = 1.15 * math.exp(-0.5 * ((local_hour - 7.75) / 1.4) ** 2)
    evening_peak = 2.35 * math.exp(-0.5 * ((local_hour - 19.0) / 2.2) ** 2)
    weekend_midday = 0.45 if (is_weekend and 10.0 <= local_hour <= 16.0) else 0.0
    base_kw = (0.55 + morning_peak + evening_peak + weekend_midday) * weather.hvac_load_factor
    ev_kw = 6.6 if (meter.has_ev_charger and (local_hour >= 21.0 or local_hour < 2.0)) else 0.0
    solar_kw = (
        4.2 * weather.solar_irradiance_factor * _local_solar_bell(local_hour)
        if meter.is_solar_bidirectional
        else 0.0
    )
    return base_kw + ev_kw - solar_kw


def _commercial_kw(
    local_hour: float,
    is_weekend: bool,
    weather: WeatherPoint,
    meter: MeterDynamicState,
) -> float:
    occupied = 8.0 <= local_hour <= 18.5
    profile_kw = (4.5 if occupied else 2.8) if is_weekend else (14.0 if occupied else 3.8)
    base_kw = profile_kw * weather.hvac_load_factor
    solar_kw = (
        8.5 * weather.solar_irradiance_factor * _local_solar_bell(local_hour)
        if meter.is_solar_bidirectional
        else 0.0
    )
    return base_kw - solar_kw


def _industrial_kw(
    local_hour: float,
    is_weekend: bool,
    weather: WeatherPoint,
    meter: MeterDynamicState,
) -> float:
    shift_bump = 12.0 if (6.0 <= local_hour <= 22.0 and not is_weekend) else 4.0
    base_kw = (38.0 + shift_bump) * (0.7 + 0.3 * weather.hvac_load_factor)
    solar_kw = (
        10.0 * weather.solar_irradiance_factor * _local_solar_bell(local_hour)
        if meter.is_solar_bidirectional
        else 0.0
    )
    return max(5.0, base_kw - solar_kw)


def _local_solar_bell(local_hour: float) -> float:
    """Local solar daylight bell curve in [0.0, 1.0] peaking at 13:00 local time."""
    if not (6.5 <= local_hour <= 19.5):
        return 0.0
    return math.sin(math.pi * (local_hour - 6.5) / 13.0)


_CLASS_CURVE_REGISTRY: Mapping[PremiseClass, _ClassCurveFn] = MappingProxyType(
    {
        PremiseClass.RESIDENTIAL: _residential_kw,
        PremiseClass.COMMERCIAL: _commercial_kw,
        PremiseClass.INDUSTRIAL: _industrial_kw,
    }
)


def compute_meter_true_kwh(
    meter: MeterDynamicState,
    timestamp_utc: datetime,
    weather: WeatherPoint,
    *,
    interval_minutes: int = 15,
) -> float:
    """Compute true physical interval energy (kWh) in the meter's local IANA timezone."""
    if timestamp_utc.tzinfo is None or timestamp_utc.utcoffset() is None:
        raise ValueError("timestamp_utc must be timezone-aware UTC")
    if isinstance(interval_minutes, bool) or interval_minutes not in (5, 15, 30, 60):
        raise ValueError(
            f"interval_minutes must be one of (5, 15, 30, 60), got {interval_minutes!r}"
        )

    local_dt = timestamp_utc.astimezone(UTC).astimezone(ZoneInfo(meter.iana_timezone))
    local_hour = local_dt.hour + (local_dt.minute / 60.0)
    is_weekend = local_dt.weekday() >= 5
    curve_fn = _CLASS_CURVE_REGISTRY[meter.premise_class]
    kw = curve_fn(local_hour, is_weekend, weather, meter) * meter.variance_factor
    kwh = kw * (interval_minutes / 60.0)
    if not meter.is_solar_bidirectional:
        kwh = max(0.0, kwh)
    return kwh


def iter_dst_aware_day_intervals(
    *,
    year: int,
    month: int,
    day: int,
    iana_timezone: str,
    interval_minutes: int = 15,
) -> tuple[datetime, ...]:
    """Return every valid local interval on a civil date (92 on 23h spring-forward, 100 on 25h fall-back)."""
    return iter_local_dst_day_timestamps(
        year=year,
        month=month,
        day=day,
        iana_timezone=iana_timezone,
        interval_minutes=interval_minutes,
    )


__all__ = [
    "compute_meter_true_kwh",
    "iter_dst_aware_day_intervals",
]
