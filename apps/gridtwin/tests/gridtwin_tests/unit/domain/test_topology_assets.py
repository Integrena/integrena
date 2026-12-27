"""Pure unit tests for GridTwin topology, dynamic meter, billing, outage & port domain models."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from gridtwin.domain import (
    BillingAccountState,
    CommsState,
    CorrelationDirection,
    CorrelationLane,
    CorrelationRecord,
    FeederBreakerState,
    FeederState,
    MeterBreakerState,
    MeterDynamicState,
    OutageAssetType,
    OutageIncidentRecord,
    PremiseClass,
    Scd2TopologyEdge,
    SubstationState,
    TraceCorrelationSummary,
    TransformerState,
    TransformerStatus,
)


def test_scd2_edge_active_at_half_open_boundaries() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 15, 0, 0, tzinfo=UTC)
    open_edge = Scd2TopologyEdge(
        service_point_code="SP-00001",
        substation_id="SUB-01",
        feeder_id="FDR-01",
        transformer_id="TX-01",
        phase_configuration="A",
        valid_from_utc=t0,
    )
    assert open_edge.is_current is True
    assert open_edge.is_active_at(t0 - timedelta(seconds=1)) is False
    assert open_edge.is_active_at(t0) is True
    assert open_edge.is_active_at(t1) is True

    closed_edge = open_edge.close_at(t1)
    assert closed_edge.is_current is False
    assert closed_edge.is_active_at(t0) is True
    assert closed_edge.is_active_at(t1 - timedelta(seconds=1)) is True
    assert closed_edge.is_active_at(t1) is False
    assert closed_edge.to_json_dict()["valid_to_utc"] == t1.isoformat()


def test_scd2_edge_rejects_naive_or_non_monotonic_timestamps() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="timezone-aware"):
        Scd2TopologyEdge(
            service_point_code="SP-00001",
            substation_id="SUB-01",
            feeder_id="FDR-01",
            transformer_id="TX-01",
            phase_configuration="A",
            valid_from_utc=datetime(2026, 6, 1, 0, 0),
        )
    with pytest.raises(ValueError, match="strictly greater"):
        Scd2TopologyEdge(
            service_point_code="SP-00001",
            substation_id="SUB-01",
            feeder_id="FDR-01",
            transformer_id="TX-01",
            phase_configuration="A",
            valid_from_utc=t0,
            valid_to_utc=t0,
        )


def test_topology_states_validate_positive_parameters() -> None:
    sub = SubstationState(substation_id="SUB-01")
    fdr = FeederState(feeder_id="FDR-01", substation_id="SUB-01")
    tx = TransformerState(transformer_id="TX-01", feeder_id="FDR-01", substation_id="SUB-01")
    assert sub.to_json_dict()["substation_id"] == "SUB-01"
    assert fdr.is_energized is True
    assert tx.is_energized is True

    tripped_fdr = FeederState(
        feeder_id="FDR-01",
        substation_id="SUB-01",
        breaker_state=FeederBreakerState.TRIPPED,
    )
    assert tripped_fdr.is_energized is False

    tripped_tx = TransformerState(
        transformer_id="TX-01",
        feeder_id="FDR-01",
        substation_id="SUB-01",
        status=TransformerStatus.TRIPPED,
    )
    assert tripped_tx.is_energized is False

    with pytest.raises(ValueError, match="nominal_voltage_kv"):
        SubstationState(substation_id="SUB-01", nominal_voltage_kv=0.0)
    with pytest.raises(ValueError, match="feeder_loss_factor"):
        SubstationState(substation_id="SUB-01", feeder_loss_factor=0.6)
    with pytest.raises(ValueError, match="rated_kva"):
        TransformerState(
            transformer_id="TX-01", feeder_id="FDR-01", substation_id="SUB-01", rated_kva=-1.0
        )


def test_meter_dynamic_state_validates_theft_multiplier_invariants() -> None:
    meter = MeterDynamicState(
        meter_serial="LG-4200001",
        service_point_code="SP-00001",
        account_number="ACCT-00001",
        hes_vendor="landis_gyr",
        premise_class=PremiseClass.COMMERCIAL,
        ct_pt_multiplier=40.0,
        breaker_state=MeterBreakerState.CLOSED,
        comms_state=CommsState.ONLINE,
        theft_bypass_ratio=0.5,
    )
    as_json = meter.to_json_dict()
    assert as_json["ct_pt_multiplier"] == 40.0
    assert as_json["theft_bypass_ratio"] == 0.5

    with pytest.raises(ValueError, match="ct_pt_multiplier"):
        MeterDynamicState(
            meter_serial="LG-1",
            service_point_code="SP-1",
            account_number="A-1",
            hes_vendor="landis_gyr",
            ct_pt_multiplier=0.0,
        )
    with pytest.raises(ValueError, match="theft_bypass_ratio"):
        MeterDynamicState(
            meter_serial="LG-1",
            service_point_code="SP-1",
            account_number="A-1",
            hes_vendor="landis_gyr",
            theft_bypass_ratio=0.99,
        )


def test_billing_outage_records_validate_timestamps() -> None:
    t0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 1, 13, 30, tzinfo=UTC)
    acct = BillingAccountState(
        account_number="ACCT-00001",
        arrears_usd=0.0,
        is_paid_in_full=True,
        last_payment_utc=t0,
    )
    assert acct.to_json_dict()["is_paid_in_full"] is True

    outage = OutageIncidentRecord(
        outage_id="gtn-out-000001",
        asset_type=OutageAssetType.TRANSFORMER,
        asset_id="TX-0101",
        affected_meter_serials=("M-1", "M-2"),
        started_at_utc=t0,
        restored_at_utc=t1,
    )
    assert outage.duration_minutes() == pytest.approx(90.0)
    assert outage.to_json_dict()["affected_meter_count"] == 2

    with pytest.raises(ValueError, match="arrears_usd"):
        BillingAccountState(account_number="ACCT-1", arrears_usd=-5.0)
    with pytest.raises(ValueError, match="restored_at_utc"):
        OutageIncidentRecord(
            outage_id="o-1",
            asset_type=OutageAssetType.FEEDER,
            asset_id="FDR-1",
            affected_meter_serials=("M-1",),
            started_at_utc=t1,
            restored_at_utc=t0,
        )


def test_correlation_summary_serializes_cleanly() -> None:
    ts = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    rec = CorrelationRecord(
        correlation_id="gtn-corr-000001",
        trace_id="ig_trc_123456",
        idempotency_key="idem-1",
        component_id="oms_core",
        lane=CorrelationLane.OUTAGE,
        direction=CorrelationDirection.RECEIVED,
        recorded_at_utc=ts,
        latency_ms=42.5,
    )
    assert rec.to_json_dict()["trace_id"] == "ig_trc_123456"

    summary = TraceCorrelationSummary(
        emitted_count=10,
        received_count=10,
        matched_correlation_count=10,
        trace_propagated_count=10,
        correlation_chain_matched_pct=100.0,
        trace_propagation_pct=100.0,
        duplicate_side_effects=0,
        p95_latency_ms=120.0,
        p99_latency_ms=180.0,
        sla_within_budget=True,
    )
    assert summary.to_json_dict()["sla_within_budget"] is True
