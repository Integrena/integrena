"""Unit tests for MdmExtractActivities (Step 1 + Step 2) and DomainError mapping."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from correlation import WorkflowLinkKind, WorkflowLinkStatus
from energy.domain.models import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    ExtractionJobStatus,
    ExtractionSliceStatus,
    MeterHesBinding,
)
from energy.domain.rules import ExtractResponseAction, PartialSlaPolicy
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.workflow import (
    CompleteExtractLinkRequestDto,
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    LoadSliceShardRequestDto,
    MdmExtractResponseWorkflowInput,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
    ReadySliceBatchDto,
    ReconcileExtractJobRequestDto,
    RecordExtractResponseRequestDto,
    SliceDeliverRequestDto,
)
from seedwork import PayloadTooLargeError, RateLimitedError, TransientError, ValidationError
from temporal.errors import raise_temporal_for_domain_error

from ..outage_detection._outage_stream_fakes import InMemoryTraceRecordLinkRepo
from ..profile_read._fakes_async import InMemoryWorkflowLinkRepo
from ._fakes import (
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryBatchManifestRepo,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)

_T0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)


def _make_binding(serial: str, vendor: str, endpoint: str) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor,
        hes_endpoint_key=endpoint,
        hes_device_id=f"dev-{serial}",
    ).unwrap()


async def _load_plan_slices(
    acts: MdmExtractActivities, plan: MultiHesSlicePlanDto
) -> list[PlannedSliceDto]:
    assert plan.slice_manifest_uri is not None
    return [
        slc
        for shard in plan.vendor_shards
        for slc in await acts.load_hes_extract_slice_shard(
            LoadSliceShardRequestDto(
                manifest_uri=plan.slice_manifest_uri,
                hes_vendor=shard.hes_vendor,
                start_index=shard.start_index,
                slice_count=shard.slice_count,
            )
        )
    ]


@pytest.mark.unit
def test_raise_for_domain_error_honors_typed_retry_metadata() -> None:
    with pytest.raises(ApplicationError) as rl_exc:
        raise_temporal_for_domain_error(
            RateLimitedError(
                code="OMS_HTTP_ERROR",
                message="Too many requests",
                retry_after_seconds=15.5,
            )
        )
    assert not rl_exc.value.non_retryable
    assert rl_exc.value.next_retry_delay == timedelta(seconds=15.5)

    with pytest.raises(ApplicationError) as non_retry_exc:
        raise_temporal_for_domain_error(
            ValidationError(
                code="OMS_HTTP_ERROR",
                message="HTTP 400 Bad Request",
                remediation_hint="Fix payload schema",
            )
        )
    assert non_retry_exc.value.non_retryable
    assert "Fix payload schema" in str(non_retry_exc.value)

    with pytest.raises(ApplicationError) as payload_exc:
        raise_temporal_for_domain_error(
            PayloadTooLargeError(code="TEMPORAL_PAYLOAD_TOO_LARGE", message="Over 2MB")
        )
    assert payload_exc.value.non_retryable

    with pytest.raises(ApplicationError) as retry_exc:
        raise_temporal_for_domain_error(
            TransientError(code="UPSTREAM_TIMEOUT", message="Timed out")
        )
    assert not retry_exc.value.non_retryable


@pytest.mark.unit
async def test_mdm_extract_activities_plan_idempotently_registers_links_trace_id() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _make_binding("M-1", "landis_gyr", "lg-east"),
            _make_binding("M-2", "itron", "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    storage = InMemoryObjectStorage(
        {"manifests/input/corr-idem.json": json.dumps(["M-1", "M-2", "M-UNMAPPED"]).encode("utf-8")}
    )
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
        workflow_link_repo=link_repo,
        clock=lambda: _T0,
    )
    cmd = MdmExtractWorkflowInput(
        correlation_id="corr-idem",
        requested_by_system="oracle_mdm",
        range_start_iso="2026-06-01T00:00:00+00:00",
        range_end_iso="2026-06-02T00:00:00+00:00",
        meter_serials_uri="manifests/input/corr-idem.json",
    )

    first_plan = await acts.resolve_and_plan_hes_slices(cmd)
    second_plan = await acts.resolve_and_plan_hes_slices(cmd)

    assert first_plan.job_id == second_plan.job_id
    assert first_plan.trace_id is not None and first_plan.trace_id.startswith("ig_trc_")
    assert first_plan.trace_id == second_plan.trace_id
    assert job_repo.jobs[first_plan.job_id].trace_id == first_plan.trace_id
    assert len(job_repo.jobs) == 1
    assert len(job_repo.slices) == 2
    assert len(link_repo.links) == 2
    assert all(lnk.root_trace_id == first_plan.trace_id for lnk in link_repo.links)
    assert all(lnk.status is WorkflowLinkStatus.WAITING for lnk in link_repo.links)
    assert second_plan.unmapped_meter_count == 1
    assert second_plan.unmapped_meter_serials_uri is not None
    assert binding_repo.batch_lookup_calls == 1


@pytest.mark.unit
async def test_mdm_extract_reconcile_marks_failed_slices_in_repository() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
        clock=lambda: _T0,
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-fin-fail",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    slice_id = (await _load_plan_slices(acts, plan))[0].slice_id
    final_status = await acts.reconcile_extraction_job(
        ReconcileExtractJobRequestDto(
            job_id=plan.job_id,
            correlation_id="corr-fin-fail",
            timed_out_slice_ids=[slice_id],
        )
    )
    assert final_status == ExtractionJobStatus.FAILED.value
    assert job_repo.slices[slice_id].status is ExtractionSliceStatus.FAILED
    assert job_repo.slices[slice_id].last_error_code == "SLA_TIMEOUT"


@pytest.mark.unit
async def test_mdm_extract_activities_reject_invalid_range() -> None:
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-bad",
                requested_by_system="oracle_mdm",
                range_start_iso="2026-06-02T00:00:00+00:00",
                range_end_iso="2026-06-01T00:00:00+00:00",
                meter_serials=["M1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "INVALID_TIME_RANGE"


@pytest.mark.unit
async def test_mdm_extract_activities_consolidated_isolates_rejected_batch() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _make_binding("M-1", "landis_gyr", "lg-east"),
            _make_binding("M-2", "itron", "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    trace_links = InMemoryTraceRecordLinkRepo()
    hes_lg = FakeHesConnector("landis_gyr")
    hes_it = FakeHesConnector("itron")
    silver = b"PAR1-consolidated"
    sha = hashlib.sha256(silver).hexdigest()
    storage = InMemoryObjectStorage({"silver/good.parquet": silver, "silver/bad.parquet": silver})
    mdm_egress = FakeMdmEgress(fail_batch_ids={"ig_bat_bad"})
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((hes_lg, hes_it)),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
        trace_record_link_repo=trace_links,
        clock=lambda: _T0,
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-unit-disp",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1", "M-2"],
        )
    )
    slices = await _load_plan_slices(acts, plan)
    for slc in slices:
        disp = await acts.dispatch_hes_extract_slice(
            DispatchSliceRequestDto(
                correlation_id="corr-unit-disp", slice=slc, trace_id=plan.trace_id
            )
        )
        assert disp.slice_id == slc.slice_id

    assert len(trace_links.links) == 2
    assert all(lnk.trace_id == plan.trace_id for lnk in trace_links.links)

    results = await acts.deliver_consolidated_batches_to_mdm(
        ConsolidatedDeliverRequestDto(
            correlation_id="corr-unit-disp",
            requested_by_system="oracle_mdm",
            job_id=plan.job_id,
            trace_id=plan.trace_id,
            batches=[
                ReadySliceBatchDto(
                    slice_id=slices[0].slice_id,
                    batch_id="ig_bat_good",
                    silver_uri="silver/good.parquet",
                    record_count=10,
                    payload_sha256=sha,
                    hes_vendor=slices[0].hes_vendor,
                ),
                ReadySliceBatchDto(
                    slice_id=slices[1].slice_id,
                    batch_id="ig_bat_bad",
                    silver_uri="silver/bad.parquet",
                    record_count=10,
                    payload_sha256=sha,
                    hes_vendor=slices[1].hes_vendor,
                ),
            ],
        )
    )
    assert [r.delivered for r in results] == [True, False]
    assert job_repo.slices[slices[0].slice_id].status is ExtractionSliceStatus.DELIVERED


@pytest.mark.unit
async def test_record_hes_extract_response_handles_streaming_duplicate_late_expired() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    trace_links = InMemoryTraceRecordLinkRepo()
    silver = b"PAR1-stream-ok"
    sha = hashlib.sha256(silver).hexdigest()
    now_ref = [_T0]
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry((FakeHesConnector("landis_gyr"),)),
        object_storage=InMemoryObjectStorage({"silver/s1.parquet": silver}),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"),)),
        workflow_link_repo=link_repo,
        trace_record_link_repo=trace_links,
        clock=lambda: now_ref[0],
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-resp-stream",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
            sla_timeout_seconds=3600,
        )
    )
    slc = (await _load_plan_slices(acts, plan))[0]
    await acts.dispatch_hes_extract_slice(
        DispatchSliceRequestDto(
            correlation_id="corr-resp-stream", slice=slc, trace_id=plan.trace_id
        )
    )

    resp_input = MdmExtractResponseWorkflowInput(
        slice_id=slc.slice_id,
        hes_vendor="landis_gyr",
        batch_id="ig_bat_1",
        silver_uri="silver/s1.parquet",
        record_count=96,
        payload_sha256=sha,
        correlation_id="corr-resp-stream",
        trace_id=plan.trace_id,
    )
    first = await acts.record_hes_extract_response(
        RecordExtractResponseRequestDto(response=resp_input, child_workflow_id="resp-wf-1")
    )
    assert first.action == ExtractResponseAction.DELIVER_SINGLE.value
    assert first.workflow_link_id is not None
    assert first.trace_id == plan.trace_id

    await acts.deliver_silver_slice_to_mdm(
        SliceDeliverRequestDto(
            correlation_id="corr-resp-stream",
            requested_by_system="oracle_mdm",
            slice_id=slc.slice_id,
            batch_id="ig_bat_1",
            silver_uri="silver/s1.parquet",
            record_count=96,
            payload_sha256=sha,
            hes_vendor="landis_gyr",
            trace_id=plan.trace_id,
        )
    )
    assert any(
        lnk.trace_id == plan.trace_id and lnk.record_id == "ig_bat_1" for lnk in trace_links.links
    )

    completed_count = await acts.complete_extract_workflow_link(
        CompleteExtractLinkRequestDto(child_workflow_id="resp-wf-1", succeeded=True)
    )
    assert completed_count == 1
    assert link_repo.links[0].status is WorkflowLinkStatus.COMPLETED

    # Duplicate response from another workflow is suppressed as NOOP
    dup = await acts.record_hes_extract_response(
        RecordExtractResponseRequestDto(response=resp_input, child_workflow_id="resp-wf-dup")
    )
    assert dup.action == ExtractResponseAction.NOOP.value

    # Expired link records a LATE_RESPONSE_SUPPRESSED audit link and returns NOOP
    plan_late = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-resp-late",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
            sla_timeout_seconds=60,
        )
    )
    late_slc = (await _load_plan_slices(acts, plan_late))[0]
    now_ref[0] = _T0 + timedelta(seconds=120)
    late = await acts.record_hes_extract_response(
        RecordExtractResponseRequestDto(
            response=MdmExtractResponseWorkflowInput(
                slice_id=late_slc.slice_id,
                hes_vendor="landis_gyr",
                batch_id="ig_bat_late",
                silver_uri="silver/s1.parquet",
                record_count=10,
                payload_sha256=sha,
            ),
            child_workflow_id="resp-wf-late",
        )
    )
    assert late.action == ExtractResponseAction.NOOP.value
    assert any(
        lnk.link_kind is WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED for lnk in link_repo.links
    )


@pytest.mark.unit
async def test_record_hes_extract_response_consolidated_waits_then_delivers_all() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _make_binding("M-1", "landis_gyr", "lg-east"),
            _make_binding("M-2", "itron", "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    silver = b"PAR1-consolidated-2"
    sha = hashlib.sha256(silver).hexdigest()
    batch_repo = InMemoryBatchManifestRepo(
        (
            BatchManifest(
                id="ig_bat_c1",
                hes_vendor="itron",
                hes_endpoint_key="itron-west",
                correlation_id="corr-resp-consol",
                bronze_uri="bronze/c1.xml",
                bronze_sha256=sha,
                bronze_bytes=len(silver),
                silver_uri="silver/c1.parquet",
                raw_row_count=20,
                valid_row_count=20,
                quarantined_row_count=0,
                duplicate_row_count=0,
                status=BatchStatus.NORMALIZED,
                received_at_utc=_T0,
            ),
        )
    )
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(
            (FakeHesConnector("landis_gyr"), FakeHesConnector("itron"))
        ),
        object_storage=InMemoryObjectStorage(
            {"silver/c1.parquet": silver, "silver/c2.parquet": silver}
        ),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"),)),
        workflow_link_repo=link_repo,
        batch_manifest_repo=batch_repo,
        clock=lambda: _T0,
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-resp-consol",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1", "M-2"],
            delivery_mode=DeliveryMode.CONSOLIDATED.value,
            partial_sla_policy=PartialSlaPolicy.FAIL_ON_PARTIAL.value,
        )
    )
    slices = await _load_plan_slices(acts, plan)
    for slc in slices:
        await acts.dispatch_hes_extract_slice(
            DispatchSliceRequestDto(correlation_id="corr-resp-consol", slice=slc)
        )

    first = await acts.record_hes_extract_response(
        RecordExtractResponseRequestDto(
            response=MdmExtractResponseWorkflowInput(
                slice_id=slices[0].slice_id,
                hes_vendor=slices[0].hes_vendor,
                batch_id="ig_bat_c1",
                silver_uri="silver/c1.parquet",
                record_count=20,
                payload_sha256=sha,
            ),
            child_workflow_id="resp-c-1",
        )
    )
    assert first.action == ExtractResponseAction.WAIT_FOR_SIBLINGS.value

    second = await acts.record_hes_extract_response(
        RecordExtractResponseRequestDto(
            response=MdmExtractResponseWorkflowInput(
                slice_id=slices[1].slice_id,
                hes_vendor=slices[1].hes_vendor,
                batch_id="ig_bat_c2",
                silver_uri="silver/c2.parquet",
                record_count=30,
                payload_sha256=sha,
            ),
            child_workflow_id="resp-c-2",
        )
    )
    assert second.action == ExtractResponseAction.DELIVER_CONSOLIDATED.value
    assert {b.slice_id for b in second.consolidated_batches} == {
        slices[0].slice_id,
        slices[1].slice_id,
    }


@pytest.mark.unit
def test_mdm_extract_input_rejects_invalid_delivery_mode() -> None:
    with pytest.raises(ValueError, match="delivery_mode"):
        MdmExtractWorkflowInput(
            correlation_id="corr-bad-mode",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M1"],
            delivery_mode="BOGUS",
        )
    with pytest.raises(ValueError, match="partial_sla_policy"):
        MdmExtractWorkflowInput(
            correlation_id="corr-bad-policy",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M1"],
            partial_sla_policy="BOGUS",
        )
