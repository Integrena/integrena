"""Unit & contract tests for ZONOS HESDB and live-meter on-demand profile read simulator endpoints."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from connectors.apps.zonos.entities.profiles import (
    ZonosProfileReadRequest,
    fetch_hesdb_profile,
    fetch_meter_profile,
)
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    PROFILE_READ_CATALOG,
    ProfileCommandDestination,
    ProfileReadName,
)
from energy.mappers.zonos.profile_mapper import map_zonos_profile_envelopes
from gridtwin.systems.common.asgi_transport import AsgiHttpClientAdapter
from gridtwin.systems.hes.zonos.server import create_zonos_simulator_app


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("profile_name", "destination"),
    list(PROFILE_READ_CATALOG.keys()),
    ids=[f"{name.value}-{dest.value}" for name, dest in PROFILE_READ_CATALOG],
)
async def test_zonos_simulator_serves_all_eight_profile_read_combinations(
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
) -> None:
    app, state = create_zonos_simulator_app()
    http_client = AsgiHttpClientAdapter(app)
    spec = PROFILE_READ_CATALOG[(profile_name, destination)]
    start_utc = (
        None
        if profile_name is ProfileReadName.INSTANTANEOUS_PROFILE
        and destination is ProfileCommandDestination.METER
        else datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    )
    end_utc = None if start_utc is None else datetime(2026, 12, 3, 0, 0, tzinfo=UTC)

    req = ZonosProfileReadRequest(
        hes_device_id="ZON-MTR-1001",
        profile_obis_canonical=spec.profile_obis_canonical,
        start_utc=start_utc,
        end_utc=end_utc,
    )
    fetch_fn = (
        fetch_hesdb_profile
        if destination is ProfileCommandDestination.HESDB
        else fetch_meter_profile
    )
    res = await fetch_fn(base_url="https://zonos.sim.local", http_client=http_client, request=req)
    assert res.is_ok, res.unwrap_err().message if res.is_err else ""
    resp = res.unwrap()
    assert resp.status_code == 200

    mapped_res = map_zonos_profile_envelopes(resp.envelopes, start_utc=start_utc, end_utc=end_utc)
    assert mapped_res.is_ok
    captures = mapped_res.unwrap()
    assert len(captures) >= 1
    assert all(len(c.values) >= 2 for c in captures)
    for capture in captures:
        assert all(
            v.obis_canonical != DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL for v in capture.values
        )
    assert state.profile_read_requests.total_count == 1


@pytest.mark.asyncio
async def test_zonos_simulator_returns_empty_captures_for_nodata_prefix() -> None:
    app, _state = create_zonos_simulator_app()
    http_client = AsgiHttpClientAdapter(app)
    res = await fetch_hesdb_profile(
        base_url="https://zonos.sim.local",
        http_client=http_client,
        request=ZonosProfileReadRequest(
            hes_device_id="NODATA-MTR-404",
            profile_obis_canonical="1-0:98.1.0*255",
            start_utc=datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
            end_utc=datetime(2026, 12, 2, 0, 0, tzinfo=UTC),
        ),
    )
    assert res.is_ok
    mapped = map_zonos_profile_envelopes(res.unwrap().envelopes)
    assert mapped.is_ok
    assert mapped.unwrap() == ()


@pytest.mark.asyncio
async def test_zonos_simulator_returns_503_for_fail_prefix() -> None:
    app, _state = create_zonos_simulator_app()
    http_client = AsgiHttpClientAdapter(app)
    res = await fetch_meter_profile(
        base_url="https://zonos.sim.local",
        http_client=http_client,
        request=ZonosProfileReadRequest(
            hes_device_id="FAIL-MTR-503",
            profile_obis_canonical="1-0:94.91.0*255",
        ),
    )
    assert res.is_err
    assert "503" in res.unwrap_err().message
