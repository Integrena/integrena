"""Pure unit tests for MeterFleetSpec, IntervalGenerationSpec, and DST transition builders."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from gridtwin.domain import (
    ErrorInjectionProfile,
    IntervalGenerationSpec,
    MeterFleetSpec,
    build_meter_fleet,
    deterministic_kwh,
    find_dst_transition_local_times,
    iter_local_dst_day_timestamps,
    iter_utc_interval_timestamps,
    resolve_dst_injection_times,
)


def _is_nonexistent_local(naive_dt: datetime, tz: ZoneInfo) -> bool:
    utc_0 = naive_dt.replace(tzinfo=tz, fold=0).astimezone(UTC)
    return utc_0.astimezone(tz).replace(tzinfo=None) != naive_dt


def _is_ambiguous_local(naive_dt: datetime, tz: ZoneInfo) -> bool:
    off_0 = naive_dt.replace(tzinfo=tz, fold=0).utcoffset()
    off_1 = naive_dt.replace(tzinfo=tz, fold=1).utcoffset()
    return off_0 != off_1


@pytest.mark.unit
def test_meter_fleet_builder_preserves_exact_solar_ratio() -> None:
    assets = build_meter_fleet(
        MeterFleetSpec(
            meter_count=10,
            hes_vendor="itron",
            feeder_count=4,
            transformers_per_feeder=2,
            solar_ratio=0.6,
        )
    )
    assert len(assets) == 10
    assert len({a.service_point_code for a in assets if a.service_point_code}) == 10
    assert sum(1 for a in assets if a.is_solar_bidirectional) == 6
    assert all(a.model_code == "ITRON-E650" for a in assets)


@pytest.mark.unit
def test_dst_day_timestamps_emit_92_spring_intervals_100_fall_intervals() -> None:
    us_spring = iter_local_dst_day_timestamps(
        year=2026, month=3, day=8, iana_timezone="America/Chicago"
    )
    us_fall = iter_local_dst_day_timestamps(
        year=2026, month=11, day=1, iana_timezone="America/Chicago"
    )
    assert len(us_spring) == 92
    assert len(us_fall) == 100
    assert len({p.astimezone(UTC) for p in us_fall}) == 100
    with pytest.raises(ValueError, match="interval_minutes"):
        iter_local_dst_day_timestamps(
            year=2026, month=3, day=8, iana_timezone="America/Chicago", interval_minutes=0
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    "iana_tz",
    ["America/Chicago", "Europe/Berlin", "Australia/Lord_Howe", "America/St_Johns"],
)
def test_find_dst_transition_local_times_exact_for_full_half_hour_zones(iana_tz: str) -> None:
    tz = ZoneInfo(iana_tz)
    transitions = find_dst_transition_local_times(iana_tz, year=2026)
    assert transitions.spring_forward_gap_local is not None
    assert transitions.fall_back_ambiguous_local is not None
    assert transitions.spring_forward_gap_minutes > 0
    assert transitions.fall_back_ambiguous_minutes > 0
    for offset in range(transitions.spring_forward_gap_minutes):
        candidate = transitions.spring_forward_gap_local + timedelta(minutes=offset)
        assert _is_nonexistent_local(candidate, tz)
    for offset in range(transitions.fall_back_ambiguous_minutes):
        candidate = transitions.fall_back_ambiguous_local + timedelta(minutes=offset)
        assert _is_ambiguous_local(candidate, tz)


@pytest.mark.unit
def test_resolve_dst_injection_times_rejects_non_dst_zone() -> None:
    with pytest.raises(ValueError, match="no Spring-Forward DST transition"):
        resolve_dst_injection_times(
            IntervalGenerationSpec(
                meter_serials=("M-1",),
                start_utc=datetime(2026, 6, 1, tzinfo=UTC),
                iana_timezone="UTC",
                error_injection=ErrorInjectionProfile(impossible_dst_rows=1),
            )
        )


@pytest.mark.unit
def test_payload_spec_rejects_invalid_parameters() -> None:
    with pytest.raises(ValueError, match="corrupt_rows"):
        ErrorInjectionProfile(corrupt_rows=-1)
    with pytest.raises(ValueError, match="meter_count"):
        MeterFleetSpec(meter_count=0)
    with pytest.raises(ValueError, match="feeder_count"):
        MeterFleetSpec(feeder_count=0)
    with pytest.raises(ValueError, match="transformers_per_feeder"):
        MeterFleetSpec(transformers_per_feeder=0)
    with pytest.raises(ValueError, match="solar_ratio"):
        MeterFleetSpec(solar_ratio=float("nan"))
    with pytest.raises(ValueError, match="meter_serials"):
        IntervalGenerationSpec(meter_serials=(), start_utc=datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(ValueError, match="timezone-aware"):
        IntervalGenerationSpec(meter_serials=("M-1",), start_utc=datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="intervals_per_meter"):
        IntervalGenerationSpec(
            meter_serials=("M-1",),
            start_utc=datetime(2026, 1, 1, tzinfo=UTC),
            intervals_per_meter=0,
        )
    with pytest.raises(ValueError, match="interval_minutes"):
        IntervalGenerationSpec(
            meter_serials=("M-1",),
            start_utc=datetime(2026, 1, 1, tzinfo=UTC),
            interval_minutes=7,
        )


@pytest.mark.unit
def test_payload_spec_computes_quarantine_totals_timestamps_kwh() -> None:
    inj = ErrorInjectionProfile(corrupt_rows=2, unknown_meter_rows=3, impossible_dst_rows=1)
    assert inj.total_injected_quarantine_rows == 6
    ts = list(
        iter_utc_interval_timestamps(
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            count=3,
            interval_minutes=15,
        )
    )
    assert len(ts) == 3
    assert deterministic_kwh(Decimal("1.000"), 1, 2) == Decimal("1.375")
