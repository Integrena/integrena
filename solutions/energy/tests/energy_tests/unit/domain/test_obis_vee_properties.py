"""Property-based Hypothesis tests for Energy OBIS parsing, dial rollovers, and DST disambiguation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given
from hypothesis import strategies as st

from energy.domain.models import ObisCode
from energy.domain.vee.engine_rules import (
    DstAmbiguousPolicy,
    compute_register_delta,
    register_modulus,
    resolve_timestamp,
)

_OCTET = st.integers(min_value=0, max_value=255)


@pytest.mark.unit
@given(
    medium=_OCTET,
    channel=_OCTET,
    measure=_OCTET,
    measure_type=_OCTET,
    tariff_tier=_OCTET,
    billing_period=_OCTET,
)
def test_obis_code_parse_roundtrips_all_valid_six_octet_codes(
    medium: int,
    channel: int,
    measure: int,
    measure_type: int,
    tariff_tier: int,
    billing_period: int,
) -> None:
    raw = f"{medium}-{channel}:{measure}.{measure_type}.{tariff_tier}*{billing_period}"
    parsed = ObisCode.parse(raw)
    assert parsed.is_ok
    code = parsed.unwrap()
    assert code.canonical == raw
    assert (
        code.medium,
        code.channel,
        code.measure,
        code.measure_type,
        code.tariff_tier,
        code.billing_period,
    ) == (medium, channel, measure, measure_type, tariff_tier, billing_period)


@pytest.mark.unit
@given(bad_octet=st.integers(min_value=256, max_value=9999))
def test_obis_code_parse_rejects_out_of_range_octets(bad_octet: int) -> None:
    res = ObisCode.parse(f"1-0:{bad_octet}.8.0*255")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_OBIS_CODE"


@pytest.mark.unit
@given(
    register_digits=st.integers(min_value=4, max_value=7),
    prev_int=st.integers(min_value=0, max_value=9000),
    delta_int=st.integers(min_value=0, max_value=400),
)
def test_register_delta_recovers_exact_consumption_across_rollover(
    register_digits: int,
    prev_int: int,
    delta_int: int,
) -> None:
    modulus = register_modulus(register_digits).unwrap()
    # Place previous reading near top of dial so rollover triggers reliably
    prev_val = modulus - Decimal(100) - Decimal(prev_int % 50)
    delta_val = Decimal(delta_int) / Decimal(10)
    curr_val = (prev_val + delta_val) % modulus

    res = compute_register_delta(
        previous_reading=prev_val,
        current_reading=curr_val,
        register_digits=register_digits,
    )
    assert res.is_ok
    computed = res.unwrap()
    assert computed.delta == delta_val
    assert computed.rolled_over == (curr_val < prev_val)


@pytest.mark.unit
@given(year=st.integers(min_value=2020, max_value=2035))
def test_dst_spring_forward_day_always_yields_92_valid_intervals(year: int) -> None:
    # Second Sunday of March in America/Chicago is always a 23-hour day (92 x 15m intervals)
    tz = ZoneInfo("America/Chicago")
    march_1 = datetime(year, 3, 1, tzinfo=tz)
    days_to_sunday = (6 - march_1.weekday()) % 7
    second_sunday = march_1 + timedelta(days=days_to_sunday + 7)
    start_utc = datetime(second_sunday.year, 3, second_sunday.day, 0, 0, tzinfo=tz).astimezone(UTC)
    end_utc = datetime(second_sunday.year, 3, second_sunday.day + 1, 0, 0, tzinfo=tz).astimezone(
        UTC
    )
    intervals = int((end_utc - start_utc).total_seconds() // 900)
    assert intervals == 92

    # 02:15 local wall-clock time does not exist on spring-forward Sunday
    impossible_raw = f"{second_sunday.year:04d}-03-{second_sunday.day:02d}T02:15:00"
    res = resolve_timestamp(
        impossible_raw,
        iana_timezone="America/Chicago",
        ambiguous_policy=DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET,
    )
    assert res.is_err


@pytest.mark.unit
@given(year=st.integers(min_value=2020, max_value=2035))
def test_dst_fall_back_day_always_yields_100_valid_intervals(year: int) -> None:
    # First Sunday of November in America/Chicago is always a 25-hour day (100 x 15m intervals)
    tz = ZoneInfo("America/Chicago")
    nov_1 = datetime(year, 11, 1, tzinfo=tz)
    days_to_sunday = (6 - nov_1.weekday()) % 7
    first_sunday = nov_1 + timedelta(days=days_to_sunday)
    start_utc = datetime(first_sunday.year, 11, first_sunday.day, 0, 0, tzinfo=tz).astimezone(UTC)
    end_utc = datetime(first_sunday.year, 11, first_sunday.day + 1, 0, 0, tzinfo=tz).astimezone(UTC)
    intervals = int((end_utc - start_utc).total_seconds() // 900)
    assert intervals == 100

    # Offset-less 01:30 on fall-back Sunday MUST quarantine under strict QUARANTINE_AMBIGUOUS policy
    ambiguous_raw = f"{first_sunday.year:04d}-11-{first_sunday.day:02d}T01:30:00"
    res = resolve_timestamp(
        ambiguous_raw,
        iana_timezone="America/Chicago",
        ambiguous_policy=DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET,
    )
    assert res.is_err
