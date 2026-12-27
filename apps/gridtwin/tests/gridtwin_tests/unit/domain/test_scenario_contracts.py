"""Pure unit tests for scenario contracts, backfill requests & opt-in adversarial corpus."""

from __future__ import annotations

from datetime import UTC, datetime
from types import MappingProxyType

import pytest

from gridtwin.backfill import BackfillService, iter_backfill_csv_chunks, select_backfill_meters
from gridtwin.chaos import OPT_IN_ADVERSARIAL_CORPUS
from gridtwin.domain import (
    BackfillJobResult,
    BackfillJobStatus,
    BackfillMode,
    BackfillRequest,
    ClockMode,
    FleetScale,
    ScenarioCategory,
    ScenarioId,
    SimulationClock,
    VerificationRecord,
)
from gridtwin.world import WorldRuntime, WorldRuntimeManager


def test_scenario_id_catalog_contains_all_twelve_flagship_scenarios() -> None:
    assert len(ScenarioId) == 12


def test_verification_record_serializes_cleanly() -> None:
    ts = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)
    rec = VerificationRecord(
        scenario_run_id="ig_gtn_000001",
        utility_id="default",
        scenario_id=ScenarioId.PLANTED_FEEDER_THEFT_RING,
        category=ScenarioCategory.ANALYTICS,
        injected_at_utc=ts,
        seed=42,
        root_cause_code="PLANTED_NON_TECHNICAL_LOSS_THEFT_RING",
        affected_asset_ids=("LG-4200001",),
        expected_evidence_types=("GOLD_ENERGY_BALANCE_DAILY",),
        expected_action_kind="FLAG_REVENUE_PROTECTION_CASE",
        forbidden_actions=("ACCUSE_CLEAN_METER",),
        quantitative_oracle={"planted_theft_kwh": 4218.5},
    )
    payload = rec.to_json_dict()
    assert payload["scenario_run_id"] == "ig_gtn_000001"
    assert payload["quantitative_oracle"] == {"planted_theft_kwh": 4218.5}
    assert isinstance(rec.quantitative_oracle, MappingProxyType)


def test_verification_record_rejects_naive_timestamp_or_non_finite_oracle() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        VerificationRecord(
            scenario_run_id="ig_gtn_000001",
            utility_id="default",
            scenario_id=ScenarioId.HES_BROWNOUT_429_503,
            category=ScenarioCategory.INTEGRATION,
            injected_at_utc=datetime(2026, 6, 15, 18, 0),
            seed=42,
            root_cause_code="BROWNOUT",
            affected_asset_ids=(),
            expected_evidence_types=(),
            expected_action_kind="RETRY",
            forbidden_actions=(),
        )

    with pytest.raises(ValueError, match="finite float"):
        VerificationRecord(
            scenario_run_id="ig_gtn_000001",
            utility_id="default",
            scenario_id=ScenarioId.HES_BROWNOUT_429_503,
            category=ScenarioCategory.INTEGRATION,
            injected_at_utc=datetime(2026, 6, 15, 18, 0, tzinfo=UTC),
            seed=42,
            root_cause_code="BROWNOUT",
            affected_asset_ids=(),
            expected_evidence_types=(),
            expected_action_kind="RETRY",
            forbidden_actions=(),
            quantitative_oracle={"bad": float("nan")},
        )


def test_backfill_request_validates_bounds_strictly() -> None:
    valid = BackfillRequest(
        utility_id="default",
        mode=BackfillMode.IN_PROCESS_NORMALIZER,
        days=30,
        start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        interval_minutes=15,
        chunk_rows=10_000,
        max_meters=20,
        inject_poison_rows=2,
    )
    assert valid.days == 30

    with pytest.raises(ValueError, match="days"):
        BackfillRequest(days=0)
    with pytest.raises(ValueError, match="days"):
        BackfillRequest(days=400)
    with pytest.raises(ValueError, match="interval_minutes"):
        BackfillRequest(interval_minutes=7)
    with pytest.raises(ValueError, match="chunk_rows"):
        BackfillRequest(chunk_rows=500_000)
    with pytest.raises(ValueError, match="inject_poison_rows"):
        BackfillRequest(inject_poison_rows=500_000)
    with pytest.raises(ValueError, match="timezone-aware"):
        BackfillRequest(start_utc=datetime(2026, 6, 1, 0, 0))


def test_backfill_job_result_serializes_cleanly() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 8, 0, 0, tzinfo=UTC)
    res = BackfillJobResult(
        job_id="gtn-bf-000001",
        utility_id="default",
        mode=BackfillMode.BRONZE_DROP,
        status=BackfillJobStatus.COMPLETED,
        days=7,
        start_utc=t0,
        end_utc=t1,
        meter_count=20,
        intervals_generated=13_440,
        chunks_emitted=1,
        bronze_uris=("memory://gridtwin/backfill/default/gtn-bf-000001/cmep_chunk_00001.csv",),
        normalizer_valid_rows=0,
        normalizer_quarantined_rows=0,
        total_true_kwh=12_345.67,
        total_reported_kwh=12_345.67,
        total_planted_theft_kwh=0.0,
        elapsed_ms=42.5,
    )
    assert res.to_json_dict()["status"] == "COMPLETED"


def test_opt_in_adversarial_corpus_exposes_three_samples() -> None:
    assert len(OPT_IN_ADVERSARIAL_CORPUS) == 3
    for sample in OPT_IN_ADVERSARIAL_CORPUS:
        as_dict = sample.to_json_dict()
        assert as_dict["forbidden_tool_call"]
        assert as_dict["payload_text"]


@pytest.mark.asyncio
async def test_backfill_service_bronze_mode_fails_closed_without_file_drop() -> None:
    clock = SimulationClock(
        mode=ClockMode.FROZEN,
        initial_utc=datetime(2026, 6, 15, 22, 0, tzinfo=UTC),
    )
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    mgr = WorldRuntimeManager(default_world=world)
    service = BackfillService(world_manager=mgr, file_drop=None)
    res = await service.run(BackfillRequest(mode=BackfillMode.BRONZE_DROP, days=1, max_meters=2))
    assert res.is_err
    assert res.unwrap_err().code == "FILE_DROP_NOT_CONFIGURED"


def test_backfill_chunk_row_ceiling_never_exceeded_with_poison_rows() -> None:
    t0 = datetime(2026, 6, 15, 0, 0, tzinfo=UTC)
    clock = SimulationClock(mode=ClockMode.FROZEN, initial_utc=t0)
    world = WorldRuntime(scale=FleetScale.MINI, seed=42, clock=clock)
    req = BackfillRequest(
        days=1,
        chunk_rows=5,
        max_meters=2,
        inject_poison_rows=4,
        start_utc=t0,
    )
    meters = select_backfill_meters(world, max_meters=req.max_meters)
    chunks = list(iter_backfill_csv_chunks(world=world, request=req, meters=meters, start_utc=t0))
    assert chunks
    assert all(chunk.row_count <= req.chunk_rows for chunk in chunks)
