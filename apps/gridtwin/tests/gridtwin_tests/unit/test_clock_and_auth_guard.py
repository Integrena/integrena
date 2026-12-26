"""Unit tests for GridTwin SimulationClock and production-refusal / admin Bearer auth guardrails."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from gridtwin.control.auth_guard import (
    assert_non_production_environment,
    verify_admin_bearer_token,
)
from gridtwin.control.cli import main as gridtwin_cli_main
from gridtwin.domain.clock import ClockMode, SimulationClock
from gridtwin.server import create_gridtwin_app
from gridtwin.world import FleetScale


@pytest.mark.unit
def test_simulation_clock_frozen_mode_advances_deterministically() -> None:
    epoch = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    clock = SimulationClock(mode=ClockMode.FROZEN, initial_utc=epoch)
    assert clock() == epoch
    assert clock.advance(timedelta(minutes=15)) == datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    snap = clock.snapshot()
    assert snap.mode is ClockMode.FROZEN
    assert snap.current_utc == datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    assert snap.speed_multiplier == 1.0


@pytest.mark.unit
def test_simulation_clock_accelerated_mode_scales_elapsed_wall_time() -> None:
    wall = [datetime(2026, 6, 1, 0, 0, tzinfo=UTC)]
    clock = SimulationClock(
        mode=ClockMode.LIVE_ACCELERATED,
        initial_utc=wall[0],
        speed_multiplier=60.0,
        wall_clock=lambda: wall[0],
    )
    wall[0] = wall[0] + timedelta(seconds=10)
    assert clock.now() == datetime(2026, 6, 1, 0, 10, tzinfo=UTC)

    updated = clock.configure(
        mode=ClockMode.LIVE_REALTIME,
        speed_multiplier=1.0,
        set_time_utc=datetime(2026, 7, 1, 0, 0, tzinfo=UTC),
    )
    assert updated.mode is ClockMode.LIVE_REALTIME
    wall[0] = wall[0] + timedelta(seconds=30)
    assert clock.now() == datetime(2026, 7, 1, 0, 0, 30, tzinfo=UTC)


@pytest.mark.unit
def test_simulation_clock_rejects_invalid_inputs() -> None:
    naive = datetime(2026, 6, 1, 0, 0)
    with pytest.raises(ValueError, match="timezone-aware"):
        SimulationClock(initial_utc=naive)
    with pytest.raises(ValueError, match="speed_multiplier"):
        SimulationClock(speed_multiplier=0.0)
    with pytest.raises(ValueError, match="speed_multiplier"):
        SimulationClock(speed_multiplier=float("nan"))
    with pytest.raises(ValueError, match="speed_multiplier"):
        SimulationClock(speed_multiplier=float("inf"))
    clock = SimulationClock()
    with pytest.raises(ValueError, match="delta"):
        clock.advance(timedelta(seconds=-1))
    with pytest.raises(ValueError, match="speed_multiplier"):
        clock.configure(speed_multiplier=-2.0)
    with pytest.raises(ValueError, match="speed_multiplier"):
        clock.configure(speed_multiplier=float("nan"))
    with pytest.raises(ValueError, match="timezone-aware"):
        clock.configure(set_time_utc=naive)


@pytest.mark.unit
def test_production_guard_refuses_boot_in_production_env() -> None:
    assert_non_production_environment({"INTEGRENA_ENV": "local"})
    with pytest.raises(RuntimeError, match="strictly non-production"):
        assert_non_production_environment({"INTEGRENA_ENV": "production"})
    with pytest.raises(RuntimeError, match="strictly non-production"):
        assert_non_production_environment({"INTEGRENA_ENV": "PROD"})


@pytest.mark.unit
def test_create_gridtwin_app_boots_cleanly_in_local_mode() -> None:
    app = create_gridtwin_app(scale=FleetScale.MINI)
    assert app.title == "GridTwin Virtual Utility"


@pytest.mark.unit
def test_verify_admin_bearer_token_uses_exact_bearer_matching() -> None:
    assert verify_admin_bearer_token(None, expected_token=None) is True
    assert verify_admin_bearer_token(None, expected_token="secret-tok") is False
    assert verify_admin_bearer_token("Basic abc", expected_token="secret-tok") is False
    assert verify_admin_bearer_token("Bearer wrong", expected_token="secret-tok") is False
    assert verify_admin_bearer_token("Bearer secret-tok", expected_token="secret-tok") is True


@pytest.mark.unit
def test_cli_refuses_execution_in_production_environment() -> None:
    with pytest.raises(RuntimeError, match="strictly non-production"):
        gridtwin_cli_main(["status"], env={"INTEGRENA_ENV": "production"})


@pytest.mark.unit
def test_twin_control_mutations_reject_missing_admin_token() -> None:
    epoch = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    clock = SimulationClock(mode=ClockMode.FROZEN, initial_utc=epoch)
    app = create_gridtwin_app(scale=FleetScale.MINI, clock=clock, admin_token="twin-secret")
    client = TestClient(app)

    assert client.get("/twin/clock").status_code == 200
    assert client.post("/twin/clock/step", json={"seconds": 900}).status_code == 401
    assert client.post("/twin/reset").status_code == 401
    assert (
        client.patch("/twin/components/hes_landis_gyr", json={"load_profile": "PEAK"}).status_code
        == 401
    )


@pytest.mark.unit
def test_twin_clock_routes_configure_step_with_admin_token() -> None:
    epoch = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    clock = SimulationClock(mode=ClockMode.FROZEN, initial_utc=epoch)
    app = create_gridtwin_app(scale=FleetScale.MINI, clock=clock, admin_token="twin-secret")
    client = TestClient(app)
    headers = {"Authorization": "Bearer twin-secret"}

    get_res = client.get("/twin/clock")
    assert get_res.status_code == 200
    assert get_res.json()["mode"] == "FROZEN"
    assert get_res.json()["current_utc"] == "2026-06-01T00:00:00+00:00"

    step_res = client.post("/twin/clock/step", json={"seconds": 900}, headers=headers)
    assert step_res.status_code == 200
    assert step_res.json()["current_utc"] == "2026-06-01T00:15:00+00:00"

    patch_res = client.patch(
        "/twin/clock",
        json={"mode": "LIVE_ACCELERATED", "speed_multiplier": 15.0},
        headers=headers,
    )
    assert patch_res.status_code == 200
    assert patch_res.json()["mode"] == "LIVE_ACCELERATED"
    assert patch_res.json()["speed_multiplier"] == 15.0

    assert client.post("/twin/reset", headers=headers).status_code == 200


@pytest.mark.unit
def test_twin_clock_routes_reject_invalid_payloads_with_remediation_hint() -> None:
    app = create_gridtwin_app(scale=FleetScale.MINI, admin_token="  twin-secret \n")
    client = TestClient(app)

    unauth = client.post("/twin/reset")
    assert unauth.status_code == 401
    assert unauth.json()["remediation_hint"]

    headers = {"Authorization": "Bearer twin-secret"}
    bad_mode = client.patch("/twin/clock", json={"mode": "WARP_SPEED"}, headers=headers)
    assert bad_mode.status_code == 400
    assert bad_mode.json()["remediation_hint"]

    bad_speed = client.patch("/twin/clock", json={"speed_multiplier": 9999999.0}, headers=headers)
    assert bad_speed.status_code == 400
    assert bad_speed.json()["remediation_hint"]

    bad_ts = client.patch("/twin/clock", json={"set_time_utc": "not-a-date"}, headers=headers)
    assert bad_ts.status_code == 400
    assert bad_ts.json()["remediation_hint"]

    overflow_step = client.post("/twin/clock/step", json={"seconds": 1e20}, headers=headers)
    assert overflow_step.status_code == 400
    assert overflow_step.json()["remediation_hint"]
