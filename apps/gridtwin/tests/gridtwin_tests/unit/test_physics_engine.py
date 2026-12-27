"""Pure deterministic unit tests for gridtwin.physics (weather, loads, Kirchhoff, DST, IEEE 1366)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from gridtwin.domain import (
    CommsState,
    MeterBreakerState,
    MeterDynamicState,
    OutageAssetType,
    OutageIncidentRecord,
    PremiseClass,
    SubstationState,
    TransformerState,
    TransformerStatus,
)
from gridtwin.physics import (
    DeterministicWeatherModel,
    compute_ieee_1366_metrics,
    compute_meter_interval,
    compute_meter_true_kwh,
    iter_dst_aware_day_intervals,
    reconcile_substation_power_flow,
    reconcile_transformer_power_flow,
)


def _sample_meter(
    *,
    serial: str = "LG-4200001",
    premise_class: PremiseClass = PremiseClass.RESIDENTIAL,
    ct_pt_multiplier: float = 1.0,
    is_solar: bool = False,
    has_ev: bool = False,
    breaker_state: MeterBreakerState = MeterBreakerState.CLOSED,
    comms_state: CommsState = CommsState.ONLINE,
    theft_bypass_ratio: float = 0.0,
) -> MeterDynamicState:
    return MeterDynamicState(
        meter_serial=serial,
        service_point_code="SP-00001",
        account_number="ACCT-00001",
        hes_vendor="landis_gyr",
        premise_class=premise_class,
        iana_timezone="America/Chicago",
        ct_pt_multiplier=ct_pt_multiplier,
        is_solar_bidirectional=is_solar,
        has_ev_charger=has_ev,
        breaker_state=breaker_state,
        comms_state=comms_state,
        theft_bypass_ratio=theft_bypass_ratio,
    )


def test_weather_model_is_deterministic_across_instances() -> None:
    ts = datetime(2026, 7, 15, 20, 0, tzinfo=UTC)
    w1 = DeterministicWeatherModel(seed=42).observe(ts, weather_zone="ZONE-SUB-01")
    w2 = DeterministicWeatherModel(seed=42).observe(ts, weather_zone="ZONE-SUB-01")
    assert w1 == w2
    assert w1.hvac_load_factor >= 1.0


def test_weather_model_summer_is_warmer_than_winter() -> None:
    model = DeterministicWeatherModel(seed=42)
    summer = model.observe(datetime(2026, 7, 20, 20, 0, tzinfo=UTC))
    winter = model.observe(datetime(2026, 1, 20, 20, 0, tzinfo=UTC))
    assert summer.ambient_temp_c > winter.ambient_temp_c + 10.0


def test_weather_model_rejects_invalid_seed_or_naive_timestamp() -> None:
    with pytest.raises(ValueError, match="not bool"):
        DeterministicWeatherModel(seed=True)
    with pytest.raises(ValueError, match="timezone-aware"):
        DeterministicWeatherModel(seed=42).observe(datetime(2026, 7, 15, 12, 0))


def test_load_profile_supports_ev_bump_solar_bidirectional_export() -> None:
    model = DeterministicWeatherModel(seed=42)
    night_utc = datetime(2026, 6, 15, 3, 0, tzinfo=UTC)  # 22:00 CDT
    noon_utc = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)  # 13:00 CDT

    plain = _sample_meter(serial="M-PLAIN")
    ev = _sample_meter(serial="M-EV", has_ev=True)
    solar = _sample_meter(serial="M-SOLAR", is_solar=True)

    w_night = model.observe(night_utc)
    w_noon = model.observe(noon_utc)
    assert compute_meter_true_kwh(ev, night_utc, w_night) > compute_meter_true_kwh(
        plain, night_utc, w_night
    )
    assert compute_meter_true_kwh(solar, noon_utc, w_noon) < compute_meter_true_kwh(
        plain, noon_utc, w_noon
    )


def test_load_profile_commercial_weekday_exceeds_weekend() -> None:
    model = DeterministicWeatherModel(seed=42)
    meter = _sample_meter(premise_class=PremiseClass.COMMERCIAL)
    weekday_utc = datetime(2026, 6, 17, 17, 0, tzinfo=UTC)  # Wed 12:00 CDT
    weekend_utc = datetime(2026, 6, 20, 17, 0, tzinfo=UTC)  # Sat 12:00 CDT
    assert compute_meter_true_kwh(meter, weekday_utc, model.observe(weekday_utc)) > (
        compute_meter_true_kwh(meter, weekend_utc, model.observe(weekend_utc))
    )


def test_load_profile_industrial_stays_positive_with_solar() -> None:
    model = DeterministicWeatherModel(seed=42)
    meter = _sample_meter(premise_class=PremiseClass.INDUSTRIAL, is_solar=True)
    ts = datetime(2026, 6, 17, 18, 0, tzinfo=UTC)
    assert compute_meter_true_kwh(meter, ts, model.observe(ts)) > 1.0


def test_dst_aware_day_intervals_match_spring_92_fall_100() -> None:
    spring = iter_dst_aware_day_intervals(
        year=2026, month=3, day=8, iana_timezone="America/Chicago"
    )
    fall = iter_dst_aware_day_intervals(year=2026, month=11, day=1, iana_timezone="America/Chicago")
    standard = iter_dst_aware_day_intervals(
        year=2026, month=6, day=15, iana_timezone="America/Chicago"
    )
    assert len(spring) == 92
    assert len(fall) == 100
    assert len(standard) == 96


def test_breaker_open_remote_yields_zero_load() -> None:
    ts = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)
    weather = DeterministicWeatherModel(seed=42).observe(ts)
    meter = _sample_meter(breaker_state=MeterBreakerState.OPEN_REMOTE)
    pt = compute_meter_interval(meter, ts, weather)
    assert pt.kwh_true == 0.0
    assert pt.kwh_primary_reported == 0.0
    assert pt.kwh_secondary_raw == 0.0
    assert pt.voltage_v == 0.0
    assert pt.breaker_state is MeterBreakerState.OPEN_REMOTE


def test_upstream_transformer_trip_deenergizes_closed_meter() -> None:
    ts = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)
    weather = DeterministicWeatherModel(seed=42).observe(ts)
    meter = _sample_meter(breaker_state=MeterBreakerState.CLOSED)
    pt = compute_meter_interval(meter, ts, weather, transformer_energized=False)
    assert pt.kwh_true == 0.0
    assert pt.breaker_state is MeterBreakerState.DE_ENERGIZED_FAULT


def test_silent_comms_drop_marks_missing_without_zeroing_true_load() -> None:
    ts = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)
    weather = DeterministicWeatherModel(seed=42).observe(ts)
    meter = _sample_meter(comms_state=CommsState.SILENT_DROP)
    pt = compute_meter_interval(meter, ts, weather)
    assert pt.is_missing is True
    assert pt.kwh_true > 0.0


def test_ct_pt_multiplier_scales_secondary_to_primary_exact() -> None:
    ts = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)
    weather = DeterministicWeatherModel(seed=42).observe(ts)
    meter = _sample_meter(premise_class=PremiseClass.COMMERCIAL, ct_pt_multiplier=40.0)
    pt = compute_meter_interval(meter, ts, weather, voltage_sag_pct=0.05)
    assert pt.kwh_secondary_raw * pt.ct_pt_multiplier == pytest.approx(
        pt.kwh_primary_reported, rel=1e-9, abs=1e-9
    )
    assert pt.voltage_v == pytest.approx(480.0 * 0.95)


def test_kirchhoff_energy_conservation_reconciles_planted_theft_exact() -> None:
    ts = datetime(2026, 6, 15, 23, 0, tzinfo=UTC)
    weather = DeterministicWeatherModel(seed=42).observe(ts)
    meters = [
        _sample_meter(serial="M-1", premise_class=PremiseClass.COMMERCIAL, ct_pt_multiplier=20.0),
        _sample_meter(
            serial="M-2",
            premise_class=PremiseClass.COMMERCIAL,
            ct_pt_multiplier=20.0,
            theft_bypass_ratio=0.65,
        ),
        _sample_meter(serial="M-3", premise_class=PremiseClass.RESIDENTIAL),
    ]
    readings = [compute_meter_interval(m, ts, weather) for m in meters]

    tx = TransformerState(
        transformer_id="TX-0101",
        feeder_id="FDR-01",
        substation_id="SUB-01",
        rated_kva=50.0,
        tech_loss_factor=0.03,
    )
    tx_flow = reconcile_transformer_power_flow(
        tx, readings, timestamp_utc=ts, ambient_temp_c=weather.ambient_temp_c
    )
    assert tx_flow.total_kwh == pytest.approx(
        tx_flow.meter_kwh_true_sum + tx_flow.technical_loss_kwh, abs=1e-9
    )
    assert tx_flow.non_technical_loss_kwh == pytest.approx(readings[1].kwh_true * 0.65, abs=1e-9)

    sub = SubstationState(substation_id="SUB-01", feeder_loss_factor=0.025)
    sub_flow = reconcile_substation_power_flow(sub, [tx_flow], timestamp_utc=ts)
    reconciled_theft = (
        sub_flow.total_kwh
        - sub_flow.feeder_loss_kwh
        - tx_flow.technical_loss_kwh
        - sub_flow.reported_meter_kwh_sum
    )
    assert reconciled_theft == pytest.approx(sub_flow.planted_theft_kwh, abs=1e-9)
    assert sub_flow.planted_theft_kwh == pytest.approx(tx_flow.non_technical_loss_kwh, abs=1e-9)
    assert tx_flow.to_json_dict()["transformer_id"] == "TX-0101"
    assert sub_flow.to_json_dict()["substation_id"] == "SUB-01"


def test_transformer_status_reflects_overload_or_tripped_cooling() -> None:
    ts = datetime(2026, 6, 15, 23, 0, tzinfo=UTC)
    weather = DeterministicWeatherModel(seed=42).observe(ts)
    heavy_meter = _sample_meter(premise_class=PremiseClass.INDUSTRIAL)
    reading = compute_meter_interval(heavy_meter, ts, weather)

    small_tx = TransformerState(
        transformer_id="TX-SMALL",
        feeder_id="FDR-01",
        substation_id="SUB-01",
        rated_kva=10.0,
    )
    overloaded = reconcile_transformer_power_flow(
        small_tx, [reading], timestamp_utc=ts, ambient_temp_c=30.0
    )
    assert overloaded.status is TransformerStatus.OVERLOADED
    assert overloaded.loading_pct > 100.0

    tripped_tx = TransformerState(
        transformer_id="TX-TRIP",
        feeder_id="FDR-01",
        substation_id="SUB-01",
        rated_kva=100.0,
        status=TransformerStatus.TRIPPED,
    )
    tripped = reconcile_transformer_power_flow(
        tripped_tx, [], timestamp_utc=ts, ambient_temp_c=25.0
    )
    assert tripped.status is TransformerStatus.TRIPPED
    assert tripped.oil_temp_c == pytest.approx(30.0)


def test_ieee_1366_metrics_exactness_with_med_filter() -> None:
    t0 = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    outages = [
        OutageIncidentRecord(
            outage_id="o-1",
            asset_type=OutageAssetType.TRANSFORMER,
            asset_id="TX-1",
            affected_meter_serials=("M1", "M2", "M3", "M4"),
            started_at_utc=t0,
            restored_at_utc=t0 + timedelta(minutes=60),
            is_major_event=False,
        ),
        OutageIncidentRecord(
            outage_id="o-2",
            asset_type=OutageAssetType.FEEDER,
            asset_id="FDR-1",
            affected_meter_serials=("M1", "M2", "M3", "M4", "M5", "M6"),
            started_at_utc=t0 + timedelta(hours=2),
            restored_at_utc=t0 + timedelta(hours=4),
            is_major_event=True,
        ),
    ]
    all_metrics = compute_ieee_1366_metrics(outages, total_customers=100)
    # CMI = 4*60 + 6*120 = 960; CI = 10; SAIDI = 9.6; SAIFI = 0.1; CAIDI = 96.0
    assert all_metrics.saidi_minutes == pytest.approx(9.6)
    assert all_metrics.saifi_count == pytest.approx(0.1)
    assert all_metrics.caidi_minutes == pytest.approx(96.0)
    assert all_metrics.major_event_outages == 1

    ex_med = compute_ieee_1366_metrics(outages, total_customers=100, include_major_events=False)
    assert ex_med.saidi_minutes == pytest.approx(2.4)
    assert ex_med.saifi_count == pytest.approx(0.04)
    assert ex_med.caidi_minutes == pytest.approx(60.0)
    assert ex_med.to_json_dict()["saidi_minutes"] == pytest.approx(2.4)

    empty = compute_ieee_1366_metrics([], total_customers=100)
    assert empty.saidi_minutes == 0.0
    assert empty.caidi_minutes == 0.0
