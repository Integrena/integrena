"""Deterministic weather series generating ambient temperature, HVAC load, solar & storm risk."""

from __future__ import annotations

import hashlib
import math
from datetime import UTC, datetime

from gridtwin.domain.telemetry import WeatherPoint


def _stable_unit_float(seed: int, key: str) -> float:
    """Derive a cross-process deterministic float in [0.0, 1.0) via SHA-256."""
    digest = hashlib.sha256(f"{seed}:{key}".encode()).digest()
    raw = int.from_bytes(digest[:8], "big")
    return raw / float(1 << 64)


class DeterministicWeatherModel:
    """Seeded weather generator with seasonal, diurnal, solar irradiance, and storm signals."""

    def __init__(self, *, seed: int = 42) -> None:
        if isinstance(seed, bool):
            raise ValueError("seed must be an int, not bool")
        self._seed = seed

    @property
    def seed(self) -> int:
        return self._seed

    def observe(
        self,
        timestamp_utc: datetime,
        *,
        weather_zone: str = "ZONE-NORTH",
    ) -> WeatherPoint:
        """Return a deterministic WeatherPoint for ``timestamp_utc`` and ``weather_zone``."""
        if timestamp_utc.tzinfo is None or timestamp_utc.utcoffset() is None:
            raise ValueError("timestamp_utc must be timezone-aware UTC")
        ts = timestamp_utc.astimezone(UTC)
        day_of_year = ts.timetuple().tm_yday
        hour_frac = ts.hour + (ts.minute / 60.0)

        # Seasonal mean temperature: peak near day 200 (mid-July ~30°C), trough near day 18 (~8°C)
        seasonal_mean_c = 19.0 + 11.0 * math.sin(2.0 * math.pi * (day_of_year - 105) / 365.25)
        # Diurnal swing: +/- 6.5°C peaking around 20:00 UTC (~15:00 US Central)
        diurnal_c = 6.5 * math.sin(2.0 * math.pi * (hour_frac - 14.0) / 24.0)

        day_key = f"{weather_zone}:{ts.year:04d}-{ts.month:02d}-{ts.day:02d}"
        daily_noise_c = (_stable_unit_float(self._seed, f"temp:{day_key}") - 0.5) * 6.0
        ambient_temp_c = seasonal_mean_c + diurnal_c + daily_noise_c

        # HVAC load sensitivity: cooling above 22°C, heating below 12°C
        cooling_deg = max(0.0, ambient_temp_c - 22.0)
        heating_deg = max(0.0, 12.0 - ambient_temp_c)
        hvac_load_factor = min(1.85, max(0.85, 1.0 + 0.035 * cooling_deg + 0.028 * heating_deg))

        # Storm & cloudiness signal
        storm_roll = _stable_unit_float(self._seed, f"storm:{day_key}:{ts.hour // 3}")
        storm_risk = max(0.0, min(1.0, (storm_roll - 0.72) / 0.28)) if storm_roll > 0.72 else 0.0
        storm_wind_kph = 12.0 + 18.0 * storm_roll + 65.0 * storm_risk

        # Solar irradiance bell curve centered at 18:00 UTC (~13:00 US Central)
        solar_angle = math.pi * (hour_frac - 12.0) / 12.0
        raw_solar = max(0.0, math.sin(solar_angle)) if 12.0 <= hour_frac <= 24.0 else 0.0
        cloud_attenuation = 1.0 - 0.65 * storm_risk
        solar_irradiance_factor = max(0.0, min(1.0, raw_solar * cloud_attenuation))

        return WeatherPoint(
            timestamp_utc=ts,
            weather_zone=weather_zone,
            ambient_temp_c=round(ambient_temp_c, 2),
            hvac_load_factor=round(hvac_load_factor, 4),
            solar_irradiance_factor=round(solar_irradiance_factor, 4),
            storm_wind_kph=round(storm_wind_kph, 2),
            storm_risk=round(storm_risk, 4),
        )


__all__ = ["DeterministicWeatherModel"]
