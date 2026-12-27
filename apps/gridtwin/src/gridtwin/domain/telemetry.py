"""Pure telemetry, weather, power-flow, and IEEE 1366 reliability value objects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from gridtwin.domain.assets import CommsState, MeterBreakerState
from gridtwin.domain.topology import TransformerStatus
from seedwork import JsonDict


@dataclass(frozen=True)
class WeatherPoint:
    """Deterministic weather observation at a given UTC timestamp and zone."""

    timestamp_utc: datetime
    weather_zone: str
    ambient_temp_c: float
    hvac_load_factor: float
    solar_irradiance_factor: float
    storm_wind_kph: float
    storm_risk: float


@dataclass(frozen=True)
class IntervalReadingPoint:
    """Physics-consistent 15-min interval reading preserving raw secondary and true primary kWh."""

    meter_serial: str
    timestamp_utc: datetime
    local_timestamp_iso: str
    kwh_true: float
    kwh_primary_reported: float
    kwh_secondary_raw: float
    ct_pt_multiplier: float
    voltage_v: float
    breaker_state: MeterBreakerState
    comms_state: CommsState
    is_missing: bool = False
    is_late_arrival: bool = False

    def to_json_dict(self) -> JsonDict:
        return {
            "meter_serial": self.meter_serial,
            "timestamp_utc": self.timestamp_utc.astimezone(UTC).isoformat(),
            "local_timestamp_iso": self.local_timestamp_iso,
            "kwh_true": round(self.kwh_true, 6),
            "kwh_primary_reported": round(self.kwh_primary_reported, 6),
            "kwh_secondary_raw": round(self.kwh_secondary_raw, 6),
            "ct_pt_multiplier": self.ct_pt_multiplier,
            "voltage_v": round(self.voltage_v, 2),
            "breaker_state": self.breaker_state.value,
            "comms_state": self.comms_state.value,
            "is_missing": self.is_missing,
            "is_late_arrival": self.is_late_arrival,
        }


@dataclass(frozen=True)
class TransformerPowerFlowPoint:
    """Kirchhoff-reconciled transformer energy balance & thermal loading snapshot."""

    transformer_id: str
    feeder_id: str
    substation_id: str
    timestamp_utc: datetime
    meter_kwh_true_sum: float
    meter_kwh_reported_sum: float
    technical_loss_kwh: float
    non_technical_loss_kwh: float
    total_kwh: float
    apparent_kva: float
    loading_pct: float
    oil_temp_c: float
    status: TransformerStatus

    def to_json_dict(self) -> JsonDict:
        return {
            "transformer_id": self.transformer_id,
            "feeder_id": self.feeder_id,
            "substation_id": self.substation_id,
            "timestamp_utc": self.timestamp_utc.astimezone(UTC).isoformat(),
            "meter_kwh_true_sum": round(self.meter_kwh_true_sum, 6),
            "meter_kwh_reported_sum": round(self.meter_kwh_reported_sum, 6),
            "technical_loss_kwh": round(self.technical_loss_kwh, 6),
            "non_technical_loss_kwh": round(self.non_technical_loss_kwh, 6),
            "total_kwh": round(self.total_kwh, 6),
            "apparent_kva": round(self.apparent_kva, 3),
            "loading_pct": round(self.loading_pct, 2),
            "oil_temp_c": round(self.oil_temp_c, 2),
            "status": self.status.value,
        }


@dataclass(frozen=True)
class SubstationPowerFlowPoint:
    """Kirchhoff-reconciled substation head-end energy balance snapshot."""

    substation_id: str
    timestamp_utc: datetime
    transformer_kwh_sum: float
    feeder_loss_kwh: float
    total_kwh: float
    total_mw: float
    bus_voltage_kv: float
    reported_meter_kwh_sum: float
    planted_theft_kwh: float

    def to_json_dict(self) -> JsonDict:
        return {
            "substation_id": self.substation_id,
            "timestamp_utc": self.timestamp_utc.astimezone(UTC).isoformat(),
            "transformer_kwh_sum": round(self.transformer_kwh_sum, 6),
            "feeder_loss_kwh": round(self.feeder_loss_kwh, 6),
            "total_kwh": round(self.total_kwh, 6),
            "total_mw": round(self.total_mw, 6),
            "bus_voltage_kv": round(self.bus_voltage_kv, 3),
            "reported_meter_kwh_sum": round(self.reported_meter_kwh_sum, 6),
            "planted_theft_kwh": round(self.planted_theft_kwh, 6),
        }


@dataclass(frozen=True)
class ReliabilityMetrics:
    """IEEE 1366 ground-truth reliability metrics computed from OutageIncidentRecord history."""

    total_customers: int
    total_customer_minutes_interrupted: float
    total_customer_interruptions: int
    saidi_minutes: float
    saifi_count: float
    caidi_minutes: float
    major_event_outages: int

    def to_json_dict(self) -> JsonDict:
        return {
            "total_customers": self.total_customers,
            "total_customer_minutes_interrupted": round(self.total_customer_minutes_interrupted, 3),
            "total_customer_interruptions": self.total_customer_interruptions,
            "saidi_minutes": round(self.saidi_minutes, 4),
            "saifi_count": round(self.saifi_count, 4),
            "caidi_minutes": round(self.caidi_minutes, 4),
            "major_event_outages": self.major_event_outages,
        }


__all__ = [
    "IntervalReadingPoint",
    "ReliabilityMetrics",
    "SubstationPowerFlowPoint",
    "TransformerPowerFlowPoint",
    "WeatherPoint",
]
