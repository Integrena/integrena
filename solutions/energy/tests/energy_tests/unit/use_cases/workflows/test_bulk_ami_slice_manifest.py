"""Unit tests for Phase P3 S3 Slice Plan Manifest Claim-Check and HesVendorSliceTracker."""

from __future__ import annotations

import json
from dataclasses import asdict

import pytest
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from energy.domain.models import MeterHesBinding
from energy.use_cases.bulk_ami_extract._child_tracker import HesVendorSliceTracker
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.contracts import (
    HesVendorExtractInput,
    HesVendorProgressDto,
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
    PlannedSliceDto,
    SliceBatchReadySignal,
    SliceFailedSignal,
)
from energy.use_cases.bulk_ami_extract.workflow import MdmHesExtractWorkflow
from seedwork import DomainError, Result, TransientError
from storage import ObjectStoragePort

from ._fakes import (
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)


def _binding(serial: str, vendor: str, endpoint: str) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor,
        hes_endpoint_key=endpoint,
        hes_device_id=f"dev-{serial}",
    ).unwrap()


def _planned_slice(slice_id: str, vendor: str) -> PlannedSliceDto:
    return PlannedSliceDto(
        slice_id=slice_id,
        job_id="ig_job_1",
        hes_vendor=vendor,
        hes_endpoint_key="ep-1",
        slice_start_iso="2026-06-01T00:00:00+00:00",
        slice_end_iso="2026-06-02T00:00:00+00:00",
        meter_serials_uri="manifests/ep-1.json",
        meter_count=10,
    )


class _FailingPutStorage(InMemoryObjectStorage):
    """ObjectStorage fake failing on slice_plan.json put_bytes (Scenario S-01)."""

    async def put_bytes(
        self,
        uri: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> Result[str, DomainError]:
        if uri.endswith("slice_plan_manifest.json"):
            return Result.fail(
                TransientError(
                    code="S3_UNAVAILABLE",
                    message="RustFS returned HTTP 503 during slice plan manifest write.",
                )
            )
        return await super().put_bytes(uri, data, content_type=content_type)


@pytest.mark.unit
async def test_slice_plan_claim_check_bounds_temporal_payload_for_large_extract() -> None:
    # 20 endpoints x 30 days = 600 landis_gyr slices (2 shards: 500 + 100) + 30 itron slices (1 shard)
    bindings = [_binding(f"M-LG-{i}", "landis_gyr", f"lg-ep-{i}") for i in range(20)] + [
        _binding("M-IT-0", "itron", "itron-ep-0")
    ]
    storage = InMemoryObjectStorage()
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(bindings),
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )

    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-t01-large",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-07-01T00:00:00+00:00",
            meter_serials=[b.meter_serial for b in bindings],
            slice_window_hours=24,
        )
    )

    serialized_bytes = len(json.dumps(asdict(plan)).encode("utf-8"))
    assert serialized_bytes < 4_096
    assert plan.slice_manifest_uri is not None
    assert [(s.hes_vendor, s.start_index, s.slice_count) for s in plan.vendor_shards] == [
        ("itron", 0, 30),
        ("landis_gyr", 0, 500),
        ("landis_gyr", 500, 100),
    ]

    lg_shard_0 = await acts.load_hes_extract_slice_shard(
        LoadSliceShardRequestDto(
            manifest_uri=plan.slice_manifest_uri,
            hes_vendor="landis_gyr",
            start_index=0,
            slice_count=500,
        )
    )
    lg_shard_1 = await acts.load_hes_extract_slice_shard(
        LoadSliceShardRequestDto(
            manifest_uri=plan.slice_manifest_uri,
            hes_vendor="landis_gyr",
            start_index=500,
            slice_count=100,
        )
    )
    assert len(lg_shard_0) == 500
    assert len(lg_shard_1) == 100
    assert len({s.slice_id for s in lg_shard_0 + lg_shard_1}) == 600


@pytest.mark.unit
async def test_slice_plan_manifest_s3_outage_fails_closed_retryable() -> None:
    storage: ObjectStoragePort = _FailingPutStorage()
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo([_binding("M-1", "landis_gyr", "lg-east")]),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )

    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-s01-s3-down",
                requested_by_system="oracle_mdm",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert not exc.value.non_retryable
    assert exc.value.type == "S3_UNAVAILABLE"


@pytest.mark.unit
async def test_load_slice_shard_rejects_corrupted_manifest_non_retryable() -> None:
    storage = InMemoryObjectStorage(
        {
            "manifests/extract/j1/corrupt.json": b"{not-json",
            "manifests/extract/j1/missing_vendor.json": b'{"itron":[]}',
        }
    )
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
    )

    with pytest.raises(ApplicationError) as corrupt_exc:
        await acts.load_hes_extract_slice_shard(
            LoadSliceShardRequestDto(
                manifest_uri="manifests/extract/j1/corrupt.json",
                hes_vendor="itron",
                start_index=0,
                slice_count=1,
            )
        )
    assert corrupt_exc.value.non_retryable
    assert corrupt_exc.value.type == "INVALID_SLICE_MANIFEST"

    with pytest.raises(ApplicationError) as missing_exc:
        await acts.load_hes_extract_slice_shard(
            LoadSliceShardRequestDto(
                manifest_uri="manifests/extract/j1/missing_vendor.json",
                hes_vendor="landis_gyr",
                start_index=0,
                slice_count=1,
            )
        )
    assert missing_exc.value.non_retryable
    assert missing_exc.value.type == "INVALID_SLICE_MANIFEST"

    with pytest.raises(ApplicationError) as oob_exc:
        await acts.load_hes_extract_slice_shard(
            LoadSliceShardRequestDto(
                manifest_uri="manifests/extract/j1/missing_vendor.json",
                hes_vendor="itron",
                start_index=0,
                slice_count=2,
            )
        )
    assert oob_exc.value.non_retryable
    assert oob_exc.value.type == "INVALID_SLICE_SHARD_RANGE"


@pytest.mark.unit
def test_hes_vendor_slice_tracker_buffers_early_signals_until_initialized() -> None:
    tracker = HesVendorSliceTracker()
    early_sig = SliceBatchReadySignal(
        slice_id="ig_slc_1",
        batch_id="ig_bat_1",
        silver_uri="silver/s1.parquet",
        record_count=96,
        payload_sha256="a" * 64,
        hes_vendor="landis_gyr",
    )
    wrong_vendor_sig = SliceBatchReadySignal(
        slice_id="ig_slc_2",
        batch_id="ig_bat_2",
        silver_uri="silver/s2.parquet",
        record_count=96,
        payload_sha256="b" * 64,
        hes_vendor="itron",
    )
    early_fail = SliceFailedSignal(
        slice_id="ig_slc_3",
        error_code="HES_TIMEOUT",
        error_detail="timed out",
    )
    tracker.accept_ready_signal(early_sig)
    tracker.accept_ready_signal(wrong_vendor_sig)
    tracker.accept_failed_signal(early_fail)

    slices = [_planned_slice(f"ig_slc_{i}", "landis_gyr") for i in (1, 2, 3)]
    cmd = HesVendorExtractInput(
        parent_workflow_id="mdm-extract:c1",
        job_id="ig_job_1",
        correlation_id="c1",
        requested_by_system="oracle_mdm",
        hes_vendor="landis_gyr",
        slice_manifest_uri="manifests/extract/ig_job_1/slice_plan.json",
        shard_start_index=0,
        shard_slice_count=3,
    )
    tracker.initialize(hes_vendor="landis_gyr", is_streaming=True, active_slices=slices, cmd=cmd)

    assert set(tracker.ready_batches.keys()) == {"ig_slc_1"}
    assert set(tracker.failed_slices.keys()) == {"ig_slc_3"}
    assert len(tracker.pending_streaming_deliveries) == 1

    can_input = tracker.build_continue_as_new_input(cmd, deadline_epoch=1_800_000_000.0)
    assert can_input.slice_manifest_uri == cmd.slice_manifest_uri
    assert can_input.shard_slice_count == 3
    assert can_input.deadline_epoch_seconds == 1_800_000_000.0
    assert len(can_input.ready_batches) == 1
    assert len(can_input.failed_slices) == 1

    # Hydrate continuation state into a fresh tracker and verify progress + finalize_result
    resumed = HesVendorSliceTracker()
    resumed.initialize(
        hes_vendor="landis_gyr", is_streaming=False, active_slices=slices, cmd=can_input
    )
    resumed.accept_ready_signal(early_sig)  # duplicate ignored
    resumed.accept_failed_signal(early_fail)  # duplicate ignored
    assert resumed.all_slices_resolved() is False
    prog = resumed.progress()
    assert prog.completed_slices == 1
    assert prog.failed_slices == 1
    outcome = resumed.finalize_result(slices)
    assert outcome.completed_slices == 1
    assert outcome.failed_slices == 1
    assert outcome.timed_out_slices == 1
    assert outcome.timed_out_slice_ids == ["ig_slc_2"]


@pytest.mark.unit
def test_hes_vendor_slice_tracker_consolidated_leaves_streaming_queue_empty() -> None:
    tracker = HesVendorSliceTracker()
    slc = _planned_slice("ig_slc_c1", "itron")
    cmd = HesVendorExtractInput(
        parent_workflow_id="mdm-extract:c2",
        job_id="ig_job_1",
        correlation_id="c2",
        requested_by_system="oracle_mdm",
        hes_vendor="itron",
        slice_manifest_uri="manifests/extract/ig_job_1/slice_plan_manifest.json",
        shard_start_index=500,
        shard_slice_count=1,
        delivery_mode="CONSOLIDATED",
    )
    tracker.initialize(hes_vendor="itron", is_streaming=False, active_slices=[slc], cmd=cmd)
    tracker.accept_ready_signal(
        SliceBatchReadySignal(
            slice_id="ig_slc_c1",
            batch_id="ig_bat_c1",
            silver_uri="silver/c1.parquet",
            record_count=12,
            payload_sha256="c" * 64,
            hes_vendor="itron",
        )
    )
    assert tracker.pending_streaming_deliveries == []
    assert tracker.progress().shard_start_index == 500


@pytest.mark.unit
def test_mdm_hes_extract_workflow_aggregates_multi_shard_vendor_progress() -> None:
    wf = MdmHesExtractWorkflow()
    wf.hes_progress_updated(
        HesVendorProgressDto(
            hes_vendor="landis_gyr",
            total_slices=500,
            dispatched_slices=500,
            completed_slices=420,
            failed_slices=5,
            timed_out_slices=0,
            shard_start_index=0,
        )
    )
    wf.hes_progress_updated(
        HesVendorProgressDto(
            hes_vendor="landis_gyr",
            total_slices=100,
            dispatched_slices=100,
            completed_slices=80,
            failed_slices=2,
            timed_out_slices=1,
            shard_start_index=500,
        )
    )
    prog = wf.progress()
    assert prog.total_slices == 600
    assert prog.completed_slices == 500
    assert prog.failed_slices == 7
    assert prog.timed_out_slices == 1
    assert prog.vendors["landis_gyr"].total_slices == 600
    assert prog.vendors["landis_gyr"].completed_slices == 500
