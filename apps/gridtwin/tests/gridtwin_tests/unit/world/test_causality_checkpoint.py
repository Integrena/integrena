"""Unit tests for SCD2 topology, CausalityEngine, atomic WorldCheckpointStore & multi-utility namespaces."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from gridtwin.domain import (
    ClockMode,
    CommsState,
    FleetScale,
    MeterBreakerState,
    SimulationClock,
)
from gridtwin.world import (
    WorldCheckpointStore,
    WorldRuntime,
    WorldRuntimeManager,
)


def _frozen_clock(ts: datetime | None = None) -> SimulationClock:
    return SimulationClock(
        mode=ClockMode.FROZEN,
        initial_utc=ts or datetime(2026, 6, 15, 18, 0, tzinfo=UTC),
    )


def test_scd2_retie_preserves_point_in_time_feeder_attribution() -> None:
    clock = _frozen_clock(datetime(2026, 6, 15, 0, 0, tzinfo=UTC))
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    meter = world.causality.list_meters()[0]
    sp_code = meter.service_point_code
    before_edge = world.topology.current_edge(sp_code)
    assert before_edge is not None

    retie_time = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    res = world.causality.retie_service_point(
        sp_code,
        substation_id=before_edge.substation_id,
        feeder_id="FDR-NORTH-99",
        transformer_id="TX-9901",
        phase_configuration="B",
        effective_at_utc=retie_time,
    )
    assert res.is_ok
    assert len(world.topology.edge_history(sp_code)) == 2
    past_edge = world.topology.edge_at(sp_code, retie_time - timedelta(minutes=1))
    future_edge = world.topology.edge_at(sp_code, retie_time + timedelta(minutes=1))
    assert past_edge is not None and past_edge.feeder_id == before_edge.feeder_id
    assert future_edge is not None and future_edge.feeder_id == "FDR-NORTH-99"


def test_transformer_trip_deenergizes_children_until_restored() -> None:
    clock = _frozen_clock(datetime(2026, 6, 15, 18, 0, tzinfo=UTC))
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    tx_id = world.topology.list_transformers()[0].transformer_id
    before_mw = world.causality.evaluate_grid_power_flow().total_mw

    incident = world.causality.trip_transformer(tx_id).unwrap()
    assert len(incident.affected_meter_serials) > 0
    for serial in incident.affected_meter_serials:
        reading = world.causality.sample_meter_reading(serial).unwrap()
        assert reading.kwh_true == 0.0
        assert reading.breaker_state is MeterBreakerState.DE_ENERGIZED_FAULT

    during_mw = world.causality.evaluate_grid_power_flow().total_mw
    assert during_mw < before_mw

    clock.advance(timedelta(minutes=45))
    closed = world.causality.restore_transformer(tx_id).unwrap()
    assert closed is not None
    assert closed.duration_minutes() == pytest.approx(45.0)
    assert world.causality.reliability_metrics().saidi_minutes > 0.0


def test_feeder_trip_restoration_updates_downstream_meters() -> None:
    clock = _frozen_clock(datetime(2026, 6, 15, 18, 0, tzinfo=UTC))
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    fdr_id = world.topology.list_feeders()[0].feeder_id

    incident = world.causality.trip_feeder(fdr_id).unwrap()
    assert len(incident.affected_meter_serials) > 0
    clock.advance(timedelta(minutes=30))
    restored = world.causality.restore_feeder(fdr_id).unwrap()
    assert restored is not None
    assert restored.duration_minutes() == pytest.approx(30.0)


def test_ami_comms_drop_keeps_substation_scada_mw_normal() -> None:
    clock = _frozen_clock(datetime(2026, 6, 15, 18, 0, tzinfo=UTC))
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    target_serials = [m.meter_serial for m in world.causality.list_meters()[:5]]
    before_mw = world.causality.evaluate_grid_power_flow().total_mw

    world.causality.set_meter_comms(target_serials, CommsState.SILENT_DROP).unwrap()
    after_mw = world.causality.evaluate_grid_power_flow().total_mw
    assert after_mw == pytest.approx(before_mw, abs=1e-9)
    for serial in target_serials:
        reading = world.causality.sample_meter_reading(serial).unwrap()
        assert reading.is_missing is True


def test_planted_theft_ratio_reconciles_in_grid_power_flow() -> None:
    clock = _frozen_clock(datetime(2026, 6, 15, 22, 0, tzinfo=UTC))
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    serial = world.causality.list_meters()[0].meter_serial

    world.causality.set_meter_theft(serial, 0.65).unwrap()
    reading = world.causality.sample_meter_reading(serial).unwrap()
    flow = world.causality.evaluate_grid_power_flow()
    assert flow.total_planted_theft_kwh == pytest.approx(reading.kwh_true * 0.65, abs=1e-6)


def test_checkpoint_persists_mutations_until_reset(tmp_path: Path) -> None:
    ckpt_path = tmp_path / "gridtwin_state.json"
    clock_a = _frozen_clock(datetime(2026, 6, 15, 18, 0, tzinfo=UTC))
    world_a = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock_a, checkpoint_path=ckpt_path)
    target_serial = world_a.causality.list_meters()[0].meter_serial
    target_acct = world_a.causality.list_meters()[0].account_number

    world_a.causality.set_meter_breaker(target_serial, MeterBreakerState.OPEN_REMOTE).unwrap()
    world_a.causality.set_meter_theft(target_serial, 0.5).unwrap()
    world_a.causality.clear_account_payment(target_acct)
    assert ckpt_path.is_file()

    # Recreate fresh WorldRuntime from same checkpoint file
    clock_b = _frozen_clock(datetime(2026, 6, 1, 0, 0, tzinfo=UTC))
    world_b = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock_b, checkpoint_path=ckpt_path)
    restored_meter = world_b.causality.get_meter(target_serial)
    assert restored_meter is not None
    assert restored_meter.breaker_state is MeterBreakerState.OPEN_REMOTE
    assert restored_meter.theft_bypass_ratio == pytest.approx(0.5)
    restored_acct = world_b.causality.get_billing_account(target_acct)
    assert restored_acct is not None and restored_acct.is_paid_in_full is True

    # Reset deletes checkpoint and restores deterministic defaults
    world_b.reset()
    assert not ckpt_path.exists()
    reset_meter = world_b.causality.get_meter(target_serial)
    assert reset_meter is not None and reset_meter.breaker_state is MeterBreakerState.CLOSED


def test_checkpoint_store_handles_corrupt_or_mismatched_schema(tmp_path: Path) -> None:
    bad_json = tmp_path / "corrupt.json"
    bad_json.write_text("{not-json", encoding="utf-8")
    assert WorldCheckpointStore(bad_json).load().is_err

    wrong_ver = tmp_path / "wrong_ver.json"
    wrong_ver.write_text('{"schema_version": 999, "state": {}}', encoding="utf-8")
    assert WorldCheckpointStore(wrong_ver).load().unwrap_err().code == "CHECKPOINT_SCHEMA_MISMATCH"


def test_world_runtime_recovers_cleanly_from_corrupt_checkpoint_payload(tmp_path: Path) -> None:
    ckpt_path = tmp_path / "broken_state.json"
    ckpt_path.write_text(
        '{"schema_version": 1, "state": {"utility_id": "default", "scale": "MINI", "seed": 42, '
        '"clock": {"mode": "INVALID_MODE", "current_utc": "not-a-date"}}}',
        encoding="utf-8",
    )
    world = WorldRuntime(
        scale=FleetScale.MINI, seed=42, clock=_frozen_clock(), checkpoint_path=ckpt_path
    )
    assert len(world.causality.list_meters()) == FleetScale.MINI.meter_count


def test_causality_retie_rejects_naive_effective_timestamp() -> None:
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=_frozen_clock())
    sp_code = world.causality.list_meters()[0].service_point_code
    res = world.causality.retie_service_point(
        sp_code,
        substation_id="SUB-NORTH-01",
        feeder_id="FDR-NORTH-99",
        transformer_id="TX-9901",
        effective_at_utc=datetime(2026, 6, 20, 12, 0),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_EFFECTIVE_TIMESTAMP"


def test_world_runtime_manager_isolates_multiple_utility_namespaces() -> None:
    default_world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=_frozen_clock())
    mgr = WorldRuntimeManager(default_world=default_world)
    north = mgr.create_namespace("utility-north", scale=FleetScale.MINI, seed=77).unwrap()
    assert mgr.list_utility_ids() == ("default", "utility-north")

    default_serial = default_world.causality.list_meters()[0].meter_serial
    default_world.causality.set_meter_breaker(
        default_serial, MeterBreakerState.OPEN_REMOTE
    ).unwrap()

    north_meters = north.causality.list_meters()
    assert all(m.breaker_state is MeterBreakerState.CLOSED for m in north_meters)
    assert mgr.create_namespace("utility-north").is_err
    assert mgr.get("nonexistent").is_err
