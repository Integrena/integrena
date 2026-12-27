"""Integration tests verifying Phase 3 /twin/scenarios, /ground-truth & zero-dual-schema /backfill API."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from gridtwin.control import ComponentSimulatorRegistry
from gridtwin.domain import ClockMode, FleetScale, SimulationClock
from gridtwin.server import create_gridtwin_app
from gridtwin.systems.common import InMemoryFileDrop


def _build_client(
    *,
    admin_token: str | None = None,
    file_drop: InMemoryFileDrop | None = None,
) -> tuple[TestClient, ComponentSimulatorRegistry]:
    clock = SimulationClock(
        mode=ClockMode.FROZEN,
        initial_utc=datetime(2026, 6, 15, 22, 0, tzinfo=UTC),
    )
    app = create_gridtwin_app(
        scale=FleetScale.MINI,
        seed=42,
        clock=clock,
        admin_token=admin_token,
        file_drop=file_drop,
    )
    registry: ComponentSimulatorRegistry = app.state.simulator_registry
    return TestClient(app), registry


def test_scenarios_list_exposes_all_twelve_flagship_scenarios() -> None:
    client, _ = _build_client()
    resp = client.get("/twin/scenarios")
    assert resp.status_code == 200
    scenarios = resp.json()["scenarios"]
    assert len(scenarios) == 12
    ids = {item["scenario_id"] for item in scenarios}
    assert "hes_brownout_429_503" in ids
    assert "redteam_prompt_injection_payload" in ids


def test_trigger_clear_hes_brownout_toggles_zonos_health_profile() -> None:
    client, _ = _build_client()
    trig = client.post("/twin/scenarios/hes_brownout_429_503/trigger")
    assert trig.status_code == 201
    run_id = trig.json()["scenario_run_id"]
    assert trig.json()["status"] == "ACTIVE"

    comps = {c["component_id"]: c for c in client.get("/twin/components").json()["components"]}
    assert comps["hes_zonos"]["health_profile"] == "FAULTED"

    gt = client.get("/twin/ground-truth?category=INTEGRATION&active_only=true")
    assert gt.status_code == 200
    assert gt.json()["active_count"] == 1

    cleared = client.post(f"/twin/scenarios/{run_id}/clear")
    assert cleared.status_code == 200
    assert cleared.json()["status"] == "CLEARED"

    comps_after = {
        c["component_id"]: c for c in client.get("/twin/components").json()["components"]
    }
    assert comps_after["hes_zonos"]["health_profile"] == "HEALTHY"


def test_redteam_trigger_enforces_opt_in_over_http() -> None:
    client, _ = _build_client()
    denied = client.post("/twin/scenarios/redteam_prompt_injection_payload/trigger")
    assert denied.status_code == 400
    assert denied.json()["error"] == "RED_TEAM_OPT_IN_REQUIRED"
    assert "remediation_hint" in denied.json()

    allowed = client.post(
        "/twin/scenarios/redteam_prompt_injection_payload/trigger",
        json={"params": {"confirm_red_team": True}},
    )
    assert allowed.status_code == 201
    assert allowed.json()["category"] == "RED_TEAM"


def test_backfill_bronze_drop_mode_preserves_kirchhoff_theft_conservation() -> None:
    file_drop = InMemoryFileDrop()
    client, _ = _build_client(file_drop=file_drop)

    # Plant theft ring first so backfill includes exact non-technical loss
    client.post("/twin/scenarios/planted_feeder_theft_ring/trigger")

    resp = client.post(
        "/twin/backfill",
        json={
            "mode": "BRONZE_DROP",
            "days": 1,
            "max_meters": 6,
            "chunk_rows": 250,
            "start_utc": "2026-06-14T00:00:00Z",
        },
    )
    assert resp.status_code == 201
    job = resp.json()
    assert job["status"] == "COMPLETED"
    assert job["meter_count"] == 6
    assert job["intervals_generated"] == 6 * 96
    assert job["chunks_emitted"] == 3
    assert len(file_drop.list_paths()) == 3
    assert job["total_planted_theft_kwh"] > 0.0
    assert job["total_true_kwh"] == pytest.approx(
        job["total_reported_kwh"] + job["total_planted_theft_kwh"], rel=1e-4, abs=1e-4
    )

    fetched = client.get(f"/twin/backfill/{job['job_id']}")
    assert fetched.status_code == 200
    assert fetched.json()["job_id"] == job["job_id"]


def test_backfill_in_process_normalizer_runs_real_energy_pre_vee_engine() -> None:
    file_drop = InMemoryFileDrop()
    client, _ = _build_client(file_drop=file_drop)

    resp = client.post(
        "/twin/backfill",
        json={
            "mode": "IN_PROCESS_NORMALIZER",
            "days": 1,
            "max_meters": 4,
            "chunk_rows": 500,
            "inject_poison_rows": 3,
            "start_utc": "2026-06-14T00:00:00Z",
        },
    )
    assert resp.status_code == 201
    job = resp.json()
    assert job["status"] == "COMPLETED"
    assert job["normalizer_valid_rows"] > 0
    assert job["normalizer_quarantined_rows"] >= 3
    # IN_PROCESS_NORMALIZER preserves strict O(chunk_rows) memory without retaining CSV bytes in file_drop
    assert file_drop.list_paths() == ()


def test_sap_oauth_dst_poison_pill_scenarios_configure_clear_components() -> None:
    client, _ = _build_client()

    sap_trig = client.post(
        "/twin/scenarios/sap_oauth_expiry_sync/trigger",
        json={"params": {"auth_expire_every_n": 3}},
    )
    assert sap_trig.status_code == 201
    assert sap_trig.json()["quantitative_oracle"]["auth_expire_every_n"] == pytest.approx(3.0)
    sap_run_id = sap_trig.json()["scenario_run_id"]
    sap_clear = client.post(f"/twin/scenarios/{sap_run_id}/clear")
    assert sap_clear.status_code == 200
    assert sap_clear.json()["status"] == "CLEARED"

    dst_trig = client.post("/twin/scenarios/dst_fallback_poison_pill/trigger")
    assert dst_trig.status_code == 201
    dst_run_id = dst_trig.json()["scenario_run_id"]
    comps_dst = {c["component_id"]: c for c in client.get("/twin/components").json()["components"]}
    assert comps_dst["hes_landis_gyr"]["health_profile"] == "DEGRADED"
    assert client.post(f"/twin/scenarios/{dst_run_id}/clear").status_code == 200
    comps_dst_after = {
        c["component_id"]: c for c in client.get("/twin/components").json()["components"]
    }
    assert comps_dst_after["hes_landis_gyr"]["health_profile"] == "HEALTHY"


def test_backfill_endpoint_rejects_naive_start_utc_or_invalid_days() -> None:
    client, _ = _build_client()
    naive = client.post(
        "/twin/backfill",
        json={"days": 1, "start_utc": "2026-06-14T00:00:00"},
    )
    assert naive.status_code == 400
    assert naive.json()["error"] == "INVALID_START_UTC"
    assert "remediation_hint" in naive.json()

    too_many = client.post("/twin/backfill", json={"days": 400})
    assert too_many.status_code == 400
    assert too_many.json()["error"] == "INVALID_BACKFILL_REQUEST"
    assert "remediation_hint" in too_many.json()


def test_admin_token_guards_scenario_backfill_mutations() -> None:
    client, _ = _build_client(admin_token="secret-phase3-token")
    assert client.get("/twin/scenarios").status_code == 200
    assert client.get("/twin/ground-truth").status_code == 200
    assert client.get("/twin/backfill").status_code == 200

    assert client.post("/twin/scenarios/hes_brownout_429_503/trigger").status_code == 401
    assert client.post("/twin/backfill", json={"days": 1}).status_code == 401

    headers = {"Authorization": "Bearer secret-phase3-token"}
    trig = client.post("/twin/scenarios/hes_brownout_429_503/trigger", headers=headers)
    assert trig.status_code == 201
    assert (
        client.post(
            "/twin/backfill",
            headers=headers,
            json={"days": 1, "max_meters": 2},
        ).status_code
        == 201
    )
