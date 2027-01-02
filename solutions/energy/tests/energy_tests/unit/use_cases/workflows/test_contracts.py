"""Unit tests for Energy Solution queues, topics, DTOs, and PipelineGraphSpec manifests."""

from __future__ import annotations

import pytest
from temporalio.converter import DataConverter

from energy.domain.catalog import default_energy_pipeline_specs
from energy.domain.models import UtilityTopic
from energy.use_cases.bulk_ami_extract.workflow import (
    CompleteExtractLinkRequestDto,
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    MdmExtractResponseWorkflowInput,
    PlannedSliceDto,
    ReadySliceBatchDto,
    ReconcileExtractJobRequestDto,
    SliceDeliverRequestDto,
)
from energy.use_cases.outage_detection.workflow import OutageEscalationSweepInput
from energy.use_cases.remote_disconnection.workflow import RemoteDisconnectInput
from temporal import DEFAULT_EGRESS_RATE_LIMIT_RPS, WorkflowTaskQueue, egress_task_queue


@pytest.mark.unit
def test_egress_task_queue_resolves_connection_slugs() -> None:
    assert egress_task_queue("landis_gyr") == "egress.landis_gyr"
    assert egress_task_queue("custom_hes") == "egress.custom_hes"
    with pytest.raises(ValueError, match="connection_slug"):
        egress_task_queue("  ")


@pytest.mark.unit
def test_pipeline_graph_manifests_export_expected_ids() -> None:
    pipeline_ids = {spec.pipeline_id for spec in default_energy_pipeline_specs()}
    assert pipeline_ids == {
        "ami_interval_ingest",
        "mdm_scheduled_extraction",
        "outage_feeder_escalation",
    }
    assert UtilityTopic.OUTAGES_REALTIME.value == "energy.outages.realtime"
    assert WorkflowTaskQueue.DEFAULT.value == "default"
    assert DEFAULT_EGRESS_RATE_LIMIT_RPS == 25.0


@pytest.mark.unit
def test_mdm_extract_claim_check_dtos_preserve_fields() -> None:
    slc = PlannedSliceDto(
        slice_id="s1",
        job_id="j1",
        hes_vendor="itron",
        hes_endpoint_key="it-1",
        slice_start_iso="2026-06-01T00:00:00+00:00",
        slice_end_iso="2026-06-02T00:00:00+00:00",
        meter_serials_uri="manifests/extractions/j1/itron/it-1.json",
        meter_count=5000,
    )
    req = DispatchSliceRequestDto("c1", slc, trace_id="ig_trc_1")
    deliver = SliceDeliverRequestDto(
        "c1", "oracle_mdm", "s1", "b1", "silver/a.parquet", 1, "a" * 64, "itron", "ig_trc_1"
    )
    reconcile = ReconcileExtractJobRequestDto("j1", "c1", failed_slice_ids=["s2"])
    ready = ReadySliceBatchDto("s1", "b1", "silver/a.parquet", 1, "a" * 64, "itron")
    resp = MdmExtractResponseWorkflowInput(
        slice_id="s1",
        hes_vendor="itron",
        batch_id="b1",
        silver_uri="silver/a.parquet",
        record_count=1,
        payload_sha256="a" * 64,
        trace_id="ig_trc_1",
    )
    complete = CompleteExtractLinkRequestDto(child_workflow_id="wf-resp-1", succeeded=True)
    assert req.slice.hes_vendor == "itron"
    assert req.slice.meter_count == 5000
    assert req.trace_id == "ig_trc_1"
    assert deliver.requested_by_system == "oracle_mdm"
    assert deliver.batch_id == "b1"
    assert reconcile.failed_slice_ids == ["s2"]
    assert ready.slice_id == "s1"
    assert resp.slice_id == "s1"
    assert complete.child_workflow_id == "wf-resp-1"


@pytest.mark.unit
def test_outage_escalation_sweep_input_enforces_positive_bounds() -> None:
    valid = OutageEscalationSweepInput(
        escalation_threshold_seconds=300,
        batch_limit=100,
        max_chunks_per_run=5,
        lease_seconds=120,
    )
    assert valid.lease_seconds == 120
    with pytest.raises(ValueError, match="escalation_threshold_seconds"):
        OutageEscalationSweepInput(escalation_threshold_seconds=0)
    with pytest.raises(ValueError, match="batch_limit"):
        OutageEscalationSweepInput(batch_limit=0)
    with pytest.raises(ValueError, match="max_chunks_per_run"):
        OutageEscalationSweepInput(max_chunks_per_run=0)
    with pytest.raises(ValueError, match="lease_seconds"):
        OutageEscalationSweepInput(lease_seconds=0)


@pytest.mark.unit
def test_mdm_extract_delivery_dtos_reject_blank_requested_by_system() -> None:
    with pytest.raises(ValueError, match="requested_by_system"):
        SliceDeliverRequestDto("c1", "  ", "s1", "b1", "silver/a.parquet", 1, "a" * 64, "itron")
    with pytest.raises(ValueError, match="requested_by_system"):
        ConsolidatedDeliverRequestDto("c1", "", "j1", [])


@pytest.mark.unit
@pytest.mark.asyncio
async def test_remote_disconnect_input_decodes_webhook_claim_check_via_temporal_converter() -> None:
    claim_check_wire_payload: dict[str, object] = {
        "raw_event_id": "ig_raw_123",
        "trace_id": "ig_trc_123",
        "correlation_id": None,
        "endpoint_slug": "gridtwin-sap-isu-realtime",
        "event_name": "meter.remote_disconnect",
        "bronze_uri": "bronze/webhooks/2026/12/29/ig_raw_123.json",
        "policy_key": "credit_disconnect_default",
    }
    converter = DataConverter.default
    encoded = await converter.encode([claim_check_wire_payload])
    decoded = await converter.decode(encoded, [RemoteDisconnectInput])
    dto = decoded[0]
    assert isinstance(dto, RemoteDisconnectInput)
    assert dto.trace_id == "ig_trc_123"
    assert dto.correlation_id is None
    assert dto.effective_correlation_id == "ig_trc_123"
    assert dto.raw_event_id == "ig_raw_123"
    assert dto.policy_key == "credit_disconnect_default"
