"""Pure Layer-2 contract unit tests for ZONOS profile JSON envelope mapper (zero I/O)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    ProfileReadErrorCode,
)
from energy.mappers.zonos.profile_mapper import map_zonos_profile_envelopes
from seedwork import JsonDict, JsonValue


def _sample_envelope(
    *,
    captured_at: str = "2026-10-14T18:30:00Z",
    include_sentinel: bool = True,
) -> JsonDict:
    values: list[JsonValue] = [
        {
            "registerId": "1-0:1.8.0*255",
            "value": 1245.5,
            "unit": "kWh",
            "measuredAt": captured_at,
        },
        {
            "registerId": "1-0:32.7.0*255",
            "value": 231.2,
            "unit": "V",
            "measuredAt": captured_at,
        },
    ]
    if include_sentinel:
        values.append(
            {
                "registerId": DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
                "value": 0,
                "unit": "1",
                "measuredAt": captured_at,
            }
        )
    return {
        "success": True,
        "value": [
            {
                "capturedAt": captured_at,
                "meteredValues": values,
            }
        ],
    }


@pytest.mark.unit
def test_zonos_mapper_normalizes_obis_to_dotted_excluding_sentinels_by_default() -> None:
    res = map_zonos_profile_envelopes([_sample_envelope()])
    assert res.is_ok
    captures = res.unwrap()
    assert len(captures) == 1
    assert captures[0].meter_at_utc == datetime(2026, 10, 14, 18, 30, 0, tzinfo=UTC)
    assert [v.obis_dotted for v in captures[0].values] == ["1.0.1.8.0.255", "1.0.32.7.0.255"]
    assert captures[0].values[0].value == 1245.5
    assert captures[0].values[0].unit == "kWh"


@pytest.mark.unit
def test_zonos_mapper_retains_sentinels_when_policy_flag_enabled() -> None:
    res = map_zonos_profile_envelopes(
        [_sample_envelope()],
        include_vendor_diagnostic_registers=True,
    )
    assert res.is_ok
    obis_codes = [v.obis_canonical for v in res.unwrap()[0].values]
    assert DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL in obis_codes


@pytest.mark.unit
def test_zonos_mapper_filters_captures_to_half_open_window() -> None:
    envelopes = [
        _sample_envelope(captured_at="2026-10-14T18:29:59Z", include_sentinel=False),
        _sample_envelope(captured_at="2026-10-14T18:30:00Z", include_sentinel=False),
        _sample_envelope(captured_at="2026-10-15T18:29:59Z", include_sentinel=False),
        _sample_envelope(captured_at="2026-10-15T18:30:00Z", include_sentinel=False),
    ]
    res = map_zonos_profile_envelopes(
        envelopes,
        start_utc=datetime(2026, 10, 14, 18, 30, 0, tzinfo=UTC),
        end_utc=datetime(2026, 10, 15, 18, 30, 0, tzinfo=UTC),
    )
    assert res.is_ok
    timestamps = [c.meter_at_utc for c in res.unwrap()]
    assert timestamps == [
        datetime(2026, 10, 14, 18, 30, 0, tzinfo=UTC),
        datetime(2026, 10, 15, 18, 29, 59, tzinfo=UTC),
    ]


@pytest.mark.unit
def test_zonos_mapper_rejects_unsuccessful_envelope() -> None:
    res = map_zonos_profile_envelopes([{"success": False, "error": "meter bus busy"}])
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadErrorCode.INTERNAL_ERROR.value


@pytest.mark.unit
def test_zonos_mapper_rejects_invalid_obis_register() -> None:
    bad: JsonDict = {
        "success": True,
        "value": [
            {
                "capturedAt": "2026-10-14T18:30:00Z",
                "meteredValues": [{"registerId": "NOT-AN-OBIS", "value": 1, "unit": "kWh"}],
            }
        ],
    }
    res = map_zonos_profile_envelopes([bad])
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadErrorCode.INTERNAL_ERROR.value


@pytest.mark.unit
def test_zonos_mapper_rejects_non_primitive_register_value() -> None:
    bad: JsonDict = {
        "success": True,
        "value": [
            {
                "capturedAt": "2026-10-14T18:30:00Z",
                "meteredValues": [
                    {"registerId": "1-0:1.8.0*255", "value": {"nested": 1}, "unit": "kWh"}
                ],
            }
        ],
    }
    res = map_zonos_profile_envelopes([bad])
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadErrorCode.INTERNAL_ERROR.value


@pytest.mark.unit
def test_zonos_mapper_falls_back_to_captured_at_when_measured_at_is_empty() -> None:
    env: JsonDict = {
        "success": True,
        "value": [
            {
                "capturedAt": "2026-10-14T18:30:00Z",
                "meteredValues": [
                    {
                        "registerId": "1-0:1.8.0*255",
                        "value": 42.0,
                        "unit": "kWh",
                        "measuredAt": "",
                    }
                ],
            }
        ],
    }
    res = map_zonos_profile_envelopes([env])
    assert res.is_ok
    captures = res.unwrap()
    assert len(captures) == 1
    assert captures[0].values[0].captured_at_utc == datetime(2026, 10, 14, 18, 30, 0, tzinfo=UTC)
