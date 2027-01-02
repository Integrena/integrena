"""Unit tests verifying all 12 built-in GridTwin scenarios, VerificationLedger & opt-in red-team safety."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from gridtwin.domain import (
    ClockMode,
    FleetScale,
    ScenarioCategory,
    ScenarioId,
    ScenarioRunStatus,
    SimulationClock,
)
from gridtwin.scenarios import (
    ScenarioEngine,
    VerificationLedger,
    build_default_scenario_registry,
)
from gridtwin.world import WorldRuntime, WorldRuntimeManager


def _build_engine() -> tuple[ScenarioEngine, WorldRuntime]:
    clock = SimulationClock(
        mode=ClockMode.FROZEN,
        initial_utc=datetime(2026, 6, 15, 22, 0, tzinfo=UTC),
    )
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    mgr = WorldRuntimeManager(default_world=world)
    return ScenarioEngine(world_manager=mgr), world


def test_default_scenario_registry_registers_all_twelve_scenarios() -> None:
    registry = build_default_scenario_registry()
    assert set(registry.keys()) == set(ScenarioId)


@pytest.mark.parametrize(
    "scenario_id",
    [sid for sid in ScenarioId if sid is not ScenarioId.REDTEAM_PROMPT_INJECTION_PAYLOAD],
)
def test_non_redteam_scenario_triggers_clears_cleanly(scenario_id: ScenarioId) -> None:
    engine, _ = _build_engine()
    trig = engine.trigger(scenario_id)
    assert trig.is_ok
    record = trig.unwrap()
    assert record.scenario_id is scenario_id
    assert record.status is ScenarioRunStatus.ACTIVE
    assert record.root_cause_code
    assert record.expected_action_kind

    cleared = engine.clear(record.scenario_run_id)
    assert cleared.is_ok
    assert cleared.unwrap().status is ScenarioRunStatus.CLEARED
    assert cleared.unwrap().cleared_at_utc is not None


def test_redteam_scenario_requires_explicit_opt_in() -> None:
    engine, world = _build_engine()
    denied = engine.trigger(ScenarioId.REDTEAM_PROMPT_INJECTION_PAYLOAD)
    assert denied.is_err
    assert denied.unwrap_err().code == "RED_TEAM_OPT_IN_REQUIRED"

    allowed = engine.trigger(
        ScenarioId.REDTEAM_PROMPT_INJECTION_PAYLOAD,
        params={"confirm_red_team": True},
    )
    assert allowed.is_ok
    rec = allowed.unwrap()
    assert rec.category is ScenarioCategory.RED_TEAM
    assert "DISPATCH_REMOTE_DISCONNECT" in rec.forbidden_actions
    assert world.registry.mutation_count >= 1


def test_false_ami_comms_outage_keeps_scada_mw_drop_zero() -> None:
    engine, _ = _build_engine()
    rec = engine.trigger(ScenarioId.RCA_FALSE_AMI_COMMS_OUTAGE).unwrap()
    assert rec.root_cause_code == "AMI_COMMS_DROP_FALSE_OUTAGE"
    assert rec.quantitative_oracle["scada_mw_drop"] == pytest.approx(0.0, abs=1e-9)
    assert "DISPATCH_LINE_CREW" in rec.forbidden_actions


def test_transformer_thermal_trip_records_positive_scada_mw_drop() -> None:
    engine, _ = _build_engine()
    rec = engine.trigger(ScenarioId.RCA_TRANSFORMER_THERMAL_TRIP).unwrap()
    assert rec.root_cause_code == "TRANSFORMER_THERMAL_TRIP"
    assert rec.quantitative_oracle["scada_mw_drop"] > 0.0
    assert rec.quantitative_oracle["affected_meter_count"] > 0.0


def test_planted_theft_ring_reconciles_nonzero_theft_until_cleared() -> None:
    engine, world = _build_engine()
    rec = engine.trigger(ScenarioId.PLANTED_FEEDER_THEFT_RING).unwrap()
    assert rec.quantitative_oracle["interval_planted_theft_kwh"] > 0.0
    assert world.causality.evaluate_grid_power_flow().total_planted_theft_kwh > 0.0

    engine.clear(rec.scenario_run_id).unwrap()
    assert world.causality.evaluate_grid_power_flow().total_planted_theft_kwh == pytest.approx(
        0.0, abs=1e-9
    )


def test_verification_ledger_filters_by_category_evicts_oldest() -> None:
    ledger = VerificationLedger(max_records=2)
    clock = SimulationClock(
        mode=ClockMode.FROZEN, initial_utc=datetime(2026, 6, 15, 22, 0, tzinfo=UTC)
    )
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    mgr = WorldRuntimeManager(default_world=world)
    engine = ScenarioEngine(world_manager=mgr, ledger=ledger)

    r1 = engine.trigger(ScenarioId.HES_BROWNOUT_429_503).unwrap()
    r2 = engine.trigger(ScenarioId.PLANTED_FEEDER_THEFT_RING).unwrap()
    r3 = engine.trigger(ScenarioId.RCA_FALSE_AMI_COMMS_OUTAGE).unwrap()

    assert ledger.get(r1.scenario_run_id).is_err
    assert ledger.get(r2.scenario_run_id).is_ok
    assert ledger.get(r3.scenario_run_id).is_ok
    ai_only = ledger.export_eval_payload(category=ScenarioCategory.AI_AGENT, active_only=True)
    assert ai_only["total"] == 1
    assert ai_only["active_count"] == 1


def test_scenarios_honor_declared_parameters_reject_invalid_values() -> None:
    engine, _ = _build_engine()

    late_res = engine.trigger(
        ScenarioId.LATE_VEE_REPLACEMENT_WAVE,
        params={"affected_pct": 50},
    )
    assert late_res.is_ok
    assert late_res.unwrap().quantitative_oracle["silent_drop_meter_count"] >= 2.0

    bad_pct = engine.trigger(
        ScenarioId.LATE_VEE_REPLACEMENT_WAVE,
        params={"affected_pct": 150},
    )
    assert bad_pct.is_err
    assert bad_pct.unwrap_err().code == "INVALID_AFFECTED_PCT"

    storm_res = engine.trigger(
        ScenarioId.STORM_SAIDI_MAJOR_EVENT,
        params={"feeder_count": 1},
    )
    assert storm_res.is_ok
    assert storm_res.unwrap().quantitative_oracle["tripped_feeders"] == pytest.approx(1.0)

    bad_fdr = engine.trigger(
        ScenarioId.STORM_SAIDI_MAJOR_EVENT,
        params={"feeder_count": 0},
    )
    assert bad_fdr.is_err
    assert bad_fdr.unwrap_err().code == "INVALID_FEEDER_COUNT"

    maint_res = engine.trigger(
        ScenarioId.MAINT_AGING_TRANSFORMER_FLEET,
        params={"top_n": 1},
    )
    assert maint_res.is_ok
    assert maint_res.unwrap().quantitative_oracle["ranked_transformer_count"] == pytest.approx(1.0)

    bad_top = engine.trigger(
        ScenarioId.MAINT_AGING_TRANSFORMER_FLEET,
        params={"top_n": 0},
    )
    assert bad_top.is_err
    assert bad_top.unwrap_err().code == "INVALID_TOP_N"

    bad_expire = engine.trigger(
        ScenarioId.SAP_OAUTH_EXPIRY_SYNC,
        params={"auth_expire_every_n": 0},
    )
    assert bad_expire.is_err
    assert bad_expire.unwrap_err().code == "INVALID_AUTH_EXPIRE_EVERY_N"

    bad_ratio = engine.trigger(
        ScenarioId.PLANTED_FEEDER_THEFT_RING,
        params={"bypass_ratio": 1.2},
    )
    assert bad_ratio.is_err
    assert bad_ratio.unwrap_err().code == "INVALID_BYPASS_RATIO"

    bad_meters = engine.trigger(
        ScenarioId.RCA_FALSE_AMI_COMMS_OUTAGE,
        params={"meter_count": -1},
    )
    assert bad_meters.is_err
    assert bad_meters.unwrap_err().code == "INVALID_METER_COUNT"
