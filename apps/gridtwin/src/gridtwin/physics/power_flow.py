"""Pure Kirchhoff energy conservation, CT/PT secondary scaling, voltage sag & thermal loading."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from gridtwin.domain.assets import CommsState, MeterBreakerState, MeterDynamicState, PremiseClass
from gridtwin.domain.telemetry import (
    IntervalReadingPoint,
    SubstationPowerFlowPoint,
    TransformerPowerFlowPoint,
    WeatherPoint,
)
from gridtwin.domain.topology import SubstationState, TransformerState, TransformerStatus
from gridtwin.physics.load_profiles import compute_meter_true_kwh

_DEFAULT_POWER_FACTOR = 0.95


def _nominal_voltage_for_class(premise_class: PremiseClass) -> float:
    return 240.0 if premise_class is PremiseClass.RESIDENTIAL else 480.0


def compute_meter_interval(
    meter: MeterDynamicState,
    timestamp_utc: datetime,
    weather: WeatherPoint,
    *,
    feeder_energized: bool = True,
    transformer_energized: bool = True,
    interval_minutes: int = 15,
    voltage_sag_pct: float = 0.0,
) -> IntervalReadingPoint:
    """Compute one meter's physics-consistent interval reading with CT/PT and theft modeling."""
    if timestamp_utc.tzinfo is None or timestamp_utc.utcoffset() is None:
        raise ValueError("timestamp_utc must be timezone-aware UTC")
    ts_utc = timestamp_utc.astimezone(UTC)
    local_iso = ts_utc.astimezone(ZoneInfo(meter.iana_timezone)).isoformat()
    upstream_energized = feeder_energized and transformer_energized
    is_missing = meter.comms_state is CommsState.SILENT_DROP

    if not upstream_energized or meter.breaker_state is not MeterBreakerState.CLOSED:
        effective_breaker = (
            MeterBreakerState.DE_ENERGIZED_FAULT
            if not upstream_energized and meter.breaker_state is MeterBreakerState.CLOSED
            else meter.breaker_state
        )
        return IntervalReadingPoint(
            meter_serial=meter.meter_serial,
            timestamp_utc=ts_utc,
            local_timestamp_iso=local_iso,
            kwh_true=0.0,
            kwh_primary_reported=0.0,
            kwh_secondary_raw=0.0,
            ct_pt_multiplier=meter.ct_pt_multiplier,
            voltage_v=0.0,
            breaker_state=effective_breaker,
            comms_state=meter.comms_state,
            is_missing=is_missing,
        )

    kwh_true = compute_meter_true_kwh(
        meter,
        ts_utc,
        weather,
        interval_minutes=interval_minutes,
    )
    kwh_primary_reported = kwh_true * (1.0 - meter.theft_bypass_ratio)
    kwh_secondary_raw = kwh_primary_reported / meter.ct_pt_multiplier
    clamped_sag = min(0.25, max(0.0, voltage_sag_pct))
    voltage_v = _nominal_voltage_for_class(meter.premise_class) * (1.0 - clamped_sag)

    return IntervalReadingPoint(
        meter_serial=meter.meter_serial,
        timestamp_utc=ts_utc,
        local_timestamp_iso=local_iso,
        kwh_true=kwh_true,
        kwh_primary_reported=kwh_primary_reported,
        kwh_secondary_raw=kwh_secondary_raw,
        ct_pt_multiplier=meter.ct_pt_multiplier,
        voltage_v=voltage_v,
        breaker_state=MeterBreakerState.CLOSED,
        comms_state=meter.comms_state,
        is_missing=is_missing,
    )


def reconcile_transformer_power_flow(
    transformer: TransformerState,
    child_readings: Sequence[IntervalReadingPoint],
    *,
    timestamp_utc: datetime,
    ambient_temp_c: float,
    interval_minutes: int = 15,
    power_factor: float = _DEFAULT_POWER_FACTOR,
) -> TransformerPowerFlowPoint:
    """Reconcile transformer Kirchhoff energy balance, thermal loading %, and oil temperature."""
    ts_utc = timestamp_utc.astimezone(UTC)
    meter_kwh_true_sum = sum(r.kwh_true for r in child_readings)
    meter_kwh_reported_sum = sum(r.kwh_primary_reported for r in child_readings)
    technical_loss_kwh = abs(meter_kwh_true_sum) * transformer.tech_loss_factor
    non_technical_loss_kwh = meter_kwh_true_sum - meter_kwh_reported_sum
    total_kwh = meter_kwh_true_sum + technical_loss_kwh

    kw = abs(total_kwh) * (60.0 / interval_minutes)
    apparent_kva = kw / power_factor if power_factor > 0.0 else kw
    loading_pct = (apparent_kva / transformer.rated_kva) * 100.0

    if transformer.status is TransformerStatus.TRIPPED:
        oil_temp_c = ambient_temp_c + 5.0
        effective_status = TransformerStatus.TRIPPED
    else:
        oil_temp_c = ambient_temp_c + 22.0 + 0.45 * loading_pct
        effective_status = (
            TransformerStatus.OVERLOADED if loading_pct >= 100.0 else TransformerStatus.HEALTHY
        )

    return TransformerPowerFlowPoint(
        transformer_id=transformer.transformer_id,
        feeder_id=transformer.feeder_id,
        substation_id=transformer.substation_id,
        timestamp_utc=ts_utc,
        meter_kwh_true_sum=meter_kwh_true_sum,
        meter_kwh_reported_sum=meter_kwh_reported_sum,
        technical_loss_kwh=technical_loss_kwh,
        non_technical_loss_kwh=non_technical_loss_kwh,
        total_kwh=total_kwh,
        apparent_kva=apparent_kva,
        loading_pct=loading_pct,
        oil_temp_c=oil_temp_c,
        status=effective_status,
    )


def reconcile_substation_power_flow(
    substation: SubstationState,
    transformer_flows: Sequence[TransformerPowerFlowPoint],
    *,
    timestamp_utc: datetime,
    interval_minutes: int = 15,
) -> SubstationPowerFlowPoint:
    """Reconcile substation head-end energy balance preserving exact Kirchhoff conservation."""
    ts_utc = timestamp_utc.astimezone(UTC)
    transformer_kwh_sum = sum(tx.total_kwh for tx in transformer_flows)
    feeder_loss_kwh = abs(transformer_kwh_sum) * substation.feeder_loss_factor
    total_kwh = transformer_kwh_sum + feeder_loss_kwh
    total_mw = (total_kwh * (60.0 / interval_minutes)) / 1000.0
    reported_meter_kwh_sum = sum(tx.meter_kwh_reported_sum for tx in transformer_flows)
    planted_theft_kwh = sum(tx.non_technical_loss_kwh for tx in transformer_flows)

    avg_loading = (
        sum(tx.loading_pct for tx in transformer_flows) / len(transformer_flows)
        if transformer_flows
        else 0.0
    )
    voltage_drop_factor = min(0.05, max(0.0, (avg_loading - 80.0) * 0.0005))
    bus_voltage_kv = substation.nominal_voltage_kv * (1.0 - voltage_drop_factor)

    return SubstationPowerFlowPoint(
        substation_id=substation.substation_id,
        timestamp_utc=ts_utc,
        transformer_kwh_sum=transformer_kwh_sum,
        feeder_loss_kwh=feeder_loss_kwh,
        total_kwh=total_kwh,
        total_mw=total_mw,
        bus_voltage_kv=bus_voltage_kv,
        reported_meter_kwh_sum=reported_meter_kwh_sum,
        planted_theft_kwh=planted_theft_kwh,
    )


__all__ = [
    "compute_meter_interval",
    "reconcile_substation_power_flow",
    "reconcile_transformer_power_flow",
]
