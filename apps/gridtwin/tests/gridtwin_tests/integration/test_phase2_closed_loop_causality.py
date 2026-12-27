"""Integration tests verifying Phase 2 closed-loop causality, correlation & checkpoints over ASGI."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient

from connectors.apps.zonos.entities.profiles import ZONOS_METER_PROFILE_READ_PATH
from energy.domain.models import (
    PROFILE_READ_CATALOG,
    ProfileCommandDestination,
    ProfileReadName,
)
from gridtwin.control import ComponentSimulatorRegistry
from gridtwin.control.transports import InMemoryOutageBusPublisher
from gridtwin.domain import ClockMode, FleetScale, MeterBreakerState, SimulationClock
from gridtwin.server import create_gridtwin_app
from gridtwin.systems.common import InMemoryFileDrop


def _build_client(
    *,
    admin_token: str | None = None,
    checkpoint_path: Path | None = None,
    file_drop: InMemoryFileDrop | None = None,
    outage_publisher: InMemoryOutageBusPublisher | None = None,
) -> tuple[TestClient, SimulationClock, ComponentSimulatorRegistry]:
    clock = SimulationClock(
        mode=ClockMode.FROZEN,
        initial_utc=datetime(2026, 6, 15, 18, 0, tzinfo=UTC),
    )
    app = create_gridtwin_app(
        scale=FleetScale.MINI,
        seed=42,
        clock=clock,
        admin_token=admin_token,
        checkpoint_path=checkpoint_path,
        file_drop=file_drop,
        outage_publisher=outage_publisher,
    )
    registry: ComponentSimulatorRegistry = app.state.simulator_registry
    return TestClient(app), clock, registry


def test_remote_disconnect_opens_breaker_on_zonos_profile_read() -> None:
    client, _, registry = _build_client()
    zonos_serial = registry.asset_registry.meter_serials_for_vendor("zonos")[0]

    # Configure ZONOS command route to SYNC_TERMINAL so remote disconnect executes immediately
    cfg = client.post(
        "/hes/zonos/twin/command-config",
        json={"default_behavior": "SYNC_TERMINAL"},
    )
    assert cfg.status_code == 200

    # Dispatch REMOTE_DISCONNECT command
    cmd_resp = client.post(
        "/hes/zonos/commands",
        headers={
            "Idempotency-Key": "disc-001",
            "X-Correlation-Id": "gtn-corr-disc-001",
            "X-Trace-Id": "ig_trc_disc_001",
        },
        json={
            "command_id": "cmd-1",
            "meter_serial": zonos_serial,
            "command_type": "REMOTE_DISCONNECT",
            "correlation_id": "gtn-corr-disc-001",
        },
    )
    assert cmd_resp.status_code == 200
    live_meter = registry.world.causality.get_meter(zonos_serial)
    assert live_meter is not None
    assert live_meter.breaker_state is MeterBreakerState.OPEN_REMOTE

    # Next ZONOS live meter profile read reflects RELAY_OPEN and 0.0 numeric values
    instant_obis = PROFILE_READ_CATALOG[
        (ProfileReadName.INSTANTANEOUS_PROFILE, ProfileCommandDestination.METER)
    ].profile_obis_canonical
    prof_resp = client.post(
        f"/hes/zonos{ZONOS_METER_PROFILE_READ_PATH}",
        json={
            "deviceId": zonos_serial,
            "profileObis": instant_obis,
        },
    )
    assert prof_resp.status_code == 200
    captures = prof_resp.json()[0]["value"]
    assert len(captures) >= 1
    assert captures[0]["relayState"] == "RELAY_OPEN"


def test_silent_comms_drop_returns_503_on_zonos_while_substation_load_stays_normal() -> None:
    client, _, registry = _build_client()
    zonos_serial = registry.asset_registry.meter_serials_for_vendor("zonos")[0]
    before_mw = client.get("/twin/overview").json()["power_flow"]["total_mw"]

    upd = client.post(
        f"/twin/topology/meters/{zonos_serial}/state",
        json={"comms_state": "SILENT_DROP"},
    )
    assert upd.status_code == 200

    instant_obis = PROFILE_READ_CATALOG[
        (ProfileReadName.INSTANTANEOUS_PROFILE, ProfileCommandDestination.METER)
    ].profile_obis_canonical
    prof_resp = client.post(
        f"/hes/zonos{ZONOS_METER_PROFILE_READ_PATH}",
        json={
            "deviceId": zonos_serial,
            "profileObis": instant_obis,
        },
    )
    assert prof_resp.status_code == 503
    assert prof_resp.json()["error"] == "METER_UNREACHABLE"

    after_mw = client.get("/twin/overview").json()["power_flow"]["total_mw"]
    assert after_mw == before_mw


def test_topology_transformer_trip_restore_retie_over_http() -> None:
    client, clock, _ = _build_client()
    topo = client.get("/twin/topology").json()
    tx_id = topo["transformers"][0]["transformer_id"]
    sp_code = topo["meters"][0]["service_point_code"]

    trip = client.post(f"/twin/topology/transformers/{tx_id}/trip")
    assert trip.status_code == 200
    assert trip.json()["affected_meter_count"] > 0

    clock.advance(timedelta(minutes=30))
    restore = client.post(f"/twin/topology/transformers/{tx_id}/restore")
    assert restore.status_code == 200
    assert restore.json()["status"] == "restored"

    retie = client.post(
        f"/twin/topology/service-points/{sp_code}/retie",
        json={
            "substation_id": "SUB-NORTH-01",
            "feeder_id": "FDR-NORTH-88",
            "transformer_id": "TX-8801",
            "phase_configuration": "C",
        },
    )
    assert retie.status_code == 200
    assert retie.json()["feeder_id"] == "FDR-NORTH-88"


def test_cis_billing_status_reflects_live_world_payment_clearance() -> None:
    client, _, registry = _build_client()
    meter = next(
        m
        for m in registry.world.causality.list_meters()
        if (acct := registry.world.causality.get_billing_account(m.account_number)) is not None
        and not acct.is_paid_in_full
    )
    before = client.post(
        "/cis/sap-isu/accounts/billing-status",
        json={"account_numbers": [meter.account_number]},
    )
    assert before.status_code == 200
    assert before.json()["accounts"][0]["is_paid_in_full"] is False

    registry.world.causality.clear_account_payment(meter.account_number)
    after = client.post(
        "/cis/sap-isu/accounts/billing-status",
        json={"account_numbers": [meter.account_number]},
    )
    assert after.status_code == 200
    assert after.json()["accounts"][0]["is_paid_in_full"] is True


def test_reconcile_verifies_end_to_end_correlation_lineage() -> None:
    outage_pub = InMemoryOutageBusPublisher()
    file_drop = InMemoryFileDrop()
    client, _, _ = _build_client(file_drop=file_drop, outage_publisher=outage_pub)

    tick_resp = client.post("/twin/components/hes_landis_gyr/tick")
    assert tick_resp.status_code == 200
    assert len(file_drop.list_paths()) == 1
    assert len(outage_pub.published_batches) == 1

    _, payloads, emitted_corr_id = outage_pub.published_batches[0]
    assert emitted_corr_id.startswith("gtn-corr-")

    oms_resp = client.post(
        "/oms/core/oms/v1/outages",
        headers={
            "Idempotency-Key": "oms-batch-001",
            "X-Correlation-Id": emitted_corr_id,
            "X-Trace-Id": "ig_trc_outage_001",
        },
        json={
            "clusterRefId": "CLUST-01",
            "outages": [
                {"meterSerial": p["meter_serial"], "detectedAtUtc": p["detected_at_utc"]}
                for p in payloads
            ],
        },
    )
    assert oms_resp.status_code == 202

    reconcile = client.get("/twin/reconcile").json()
    corr = reconcile["correlation"]
    assert corr["matched_correlation_count"] == 1
    assert corr["trace_propagated_count"] == 1
    assert corr["correlation_chain_matched_pct"] == 100.0
    assert corr["trace_propagation_pct"] == 100.0
    assert corr["duplicate_side_effects"] == 0
    assert corr["sla_within_budget"] is True


def test_admin_token_guards_topology_mutations_namespaces() -> None:
    client, _, _ = _build_client(admin_token="secret-twin-token")
    assert client.get("/twin/overview").status_code == 200
    assert client.get("/twin/namespaces").status_code == 200

    unauth = client.post("/twin/namespaces", json={"utility_id": "utility-west"})
    assert unauth.status_code == 401
    assert "remediation_hint" in unauth.json()

    auth = client.post(
        "/twin/namespaces",
        headers={"Authorization": "Bearer secret-twin-token"},
        json={"utility_id": "utility-west", "scale": "MINI", "seed": 99},
    )
    assert auth.status_code == 201
    assert "utility-west" in client.get("/twin/namespaces").json()["namespaces"]


def test_checkpoint_survives_app_recreation_until_reset(tmp_path: Path) -> None:
    ckpt = tmp_path / "gridtwin_app_state.json"
    client_a, _, _ = _build_client(checkpoint_path=ckpt)
    meter_serial = client_a.get("/twin/topology").json()["meters"][0]["meter_serial"]

    client_a.post(
        f"/twin/topology/meters/{meter_serial}/state",
        json={"theft_bypass_ratio": 0.4},
    )
    assert ckpt.is_file()

    client_b, _, _ = _build_client(checkpoint_path=ckpt)
    restored_meters = client_b.get("/twin/topology").json()["meters"]
    match = next(m for m in restored_meters if m["meter_serial"] == meter_serial)
    assert match["theft_bypass_ratio"] == 0.4

    reset_resp = client_b.post("/twin/reset")
    assert reset_resp.status_code == 200
    assert not ckpt.exists()


def test_meter_state_patch_is_atomic_on_invalid_theft_ratio() -> None:
    client, _, registry = _build_client()
    meter_serial = registry.world.causality.list_meters()[0].meter_serial

    bad_resp = client.post(
        f"/twin/topology/meters/{meter_serial}/state",
        json={"breaker_state": "OPEN_REMOTE", "theft_bypass_ratio": 5.0},
    )
    assert bad_resp.status_code == 400
    assert bad_resp.json()["error"] == "INVALID_THEFT_RATIO"
    assert "remediation_hint" in bad_resp.json()
    meter = registry.world.causality.get_meter(meter_serial)
    assert meter is not None
    assert meter.breaker_state is MeterBreakerState.CLOSED


def test_retie_endpoint_rejects_naive_effective_timestamp() -> None:
    client, _, registry = _build_client()
    sp_code = registry.world.causality.list_meters()[0].service_point_code

    bad_resp = client.post(
        f"/twin/topology/service-points/{sp_code}/retie",
        json={
            "substation_id": "SUB-NORTH-01",
            "feeder_id": "FDR-NORTH-88",
            "transformer_id": "TX-8801",
            "effective_at_utc": "2026-06-20T12:00:00",
        },
    )
    assert bad_resp.status_code == 400
    assert bad_resp.json()["error"] == "INVALID_EFFECTIVE_TIMESTAMP"
    assert "remediation_hint" in bad_resp.json()
