"""Unit tests for Bulk AMI S3 Slice Plan Manifest Claim-Check & SLA expiry settlement."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from correlation import WorkflowLink, WorkflowLinkStatus
from energy.domain.catalog import EnergyWorkflowType
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    MeterHesBinding,
)
from energy.domain.rules import (
    PartialSlaPolicy,
    decode_extract_link_secondary_key,
    encode_extract_link_secondary_key,
)
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.response import handle_expired_extract_links
from energy.use_cases.bulk_ami_extract.workflow import (
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
)
from seedwork import DomainError, Result, TransientError
from storage import ObjectStoragePort

from ._fakes import (
    FakeMdmEgress,
    InMemoryBatchManifestRepo,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)

_T0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)


def _binding(serial: str, vendor: str, endpoint: str) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor,
        hes_endpoint_key=endpoint,
        hes_device_id=f"dev-{serial}",
    ).unwrap()


class _FailingPutStorage(InMemoryObjectStorage):
    """ObjectStorage fake failing on slice_plan_manifest.json put_bytes."""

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
    assert plan.trace_id is not None and plan.trace_id.startswith("ig_trc_")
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
def test_extract_link_secondary_key_roundtrips_job_id_policy() -> None:
    encoded = encode_extract_link_secondary_key("ig_job_42", PartialSlaPolicy.FAIL_ON_PARTIAL.value)
    assert encoded == "ig_job_42|FAIL_ON_PARTIAL"
    assert decode_extract_link_secondary_key(encoded) == ("ig_job_42", "FAIL_ON_PARTIAL")
    assert decode_extract_link_secondary_key("ig_job_plain") == ("ig_job_plain", "")
    assert decode_extract_link_secondary_key(None) == ("", "")


@pytest.mark.unit
async def test_expired_extract_links_settle_consolidated_deliver_partial() -> None:
    job_repo = InMemoryExtractionJobRepo()
    silver = b"PAR1-partial-ok"
    sha = hashlib.sha256(silver).hexdigest()
    storage = InMemoryObjectStorage({"silver/s1.parquet": silver})
    batch_repo = InMemoryBatchManifestRepo(
        (
            BatchManifest(
                id="ig_bat_s1",
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-east",
                correlation_id="corr-exp-partial",
                bronze_uri="bronze/s1.xml",
                bronze_sha256=sha,
                bronze_bytes=len(silver),
                silver_uri="silver/s1.parquet",
                raw_row_count=50,
                valid_row_count=50,
                quarantined_row_count=0,
                duplicate_row_count=0,
                status=BatchStatus.NORMALIZED,
                received_at_utc=_T0,
            ),
        )
    )
    mdm_egress = FakeMdmEgress("oracle_mdm")
    job = ExtractionJob(
        id="ig_job_exp_1",
        trace_id="ig_trc_exp_1",
        correlation_id="corr-exp-partial",
        temporal_workflow_id="mdm-extract:corr-exp-partial",
        requested_by_system="oracle_mdm",
        range_start_utc=_T0,
        range_end_utc=_T1,
        delivery_mode=DeliveryMode.CONSOLIDATED,
        total_slices=2,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=_T0,
    )
    await job_repo.save_job(job)
    await job_repo.save_slices(
        (
            ExtractionSlice(
                id="ig_slc_recv",
                job_id=job.id,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-east",
                slice_start_utc=_T0,
                slice_end_utc=_T1,
                meter_count=50,
                status=ExtractionSliceStatus.RECEIVED,
                batch_manifest_id="ig_bat_s1",
            ),
            ExtractionSlice(
                id="ig_slc_late",
                job_id=job.id,
                hes_vendor="itron",
                hes_endpoint_key="itron-west",
                slice_start_utc=_T0,
                slice_end_utc=_T1,
                meter_count=50,
                status=ExtractionSliceStatus.DISPATCHED,
            ),
        )
    )
    expired_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        parent_workflow_id=job.temporal_workflow_id,
        parent_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT.value,
        child_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
        correlation_key="ig_slc_late",
        secondary_key=encode_extract_link_secondary_key(
            job.id, PartialSlaPolicy.DELIVER_PARTIAL.value
        ),
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=_T1 - timedelta(minutes=1),
        clock=lambda: _T1,
    )

    handled = await handle_expired_extract_links(
        extraction_job_repo=job_repo,
        batch_manifest_repo=batch_repo,
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
        object_storage=storage,
        max_decoded_table_bytes=10_000_000,
        expired_links=(expired_link,),
        now_utc=_T1,
        clock=lambda: _T1,
    )
    assert handled == 1
    assert len(mdm_egress.deliveries) == 1
    assert job_repo.slices["ig_slc_recv"].status is ExtractionSliceStatus.DELIVERED
    assert job_repo.slices["ig_slc_late"].status is ExtractionSliceStatus.FAILED
    assert job_repo.slices["ig_slc_late"].last_error_code == "SLA_TIMEOUT"
    assert job_repo.jobs[job.id].status is ExtractionJobStatus.PARTIAL_SLA


@pytest.mark.unit
async def test_expired_extract_links_fail_on_partial_aborts_received_slices() -> None:
    job_repo = InMemoryExtractionJobRepo()
    mdm_egress = FakeMdmEgress("oracle_mdm")
    job = ExtractionJob(
        id="ig_job_exp_2",
        trace_id="ig_trc_exp_2",
        correlation_id="corr-exp-fail",
        temporal_workflow_id="mdm-extract:corr-exp-fail",
        requested_by_system="oracle_mdm",
        range_start_utc=_T0,
        range_end_utc=_T1,
        delivery_mode=DeliveryMode.CONSOLIDATED,
        total_slices=2,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=_T0,
    )
    await job_repo.save_job(job)
    await job_repo.save_slices(
        (
            ExtractionSlice(
                id="ig_slc_r1",
                job_id=job.id,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-east",
                slice_start_utc=_T0,
                slice_end_utc=_T1,
                meter_count=50,
                status=ExtractionSliceStatus.RECEIVED,
                batch_manifest_id="ig_bat_r1",
            ),
            ExtractionSlice(
                id="ig_slc_t1",
                job_id=job.id,
                hes_vendor="itron",
                hes_endpoint_key="itron-west",
                slice_start_utc=_T0,
                slice_end_utc=_T1,
                meter_count=50,
                status=ExtractionSliceStatus.DISPATCHED,
            ),
        )
    )
    expired_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        parent_workflow_id=job.temporal_workflow_id,
        parent_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT.value,
        child_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
        correlation_key="ig_slc_t1",
        secondary_key=encode_extract_link_secondary_key(
            job.id, PartialSlaPolicy.FAIL_ON_PARTIAL.value
        ),
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=_T1 - timedelta(minutes=1),
        clock=lambda: _T1,
    )

    handled = await handle_expired_extract_links(
        extraction_job_repo=job_repo,
        batch_manifest_repo=InMemoryBatchManifestRepo(),
        mdm_registry=MdmEgressRegistry((mdm_egress,)),
        object_storage=InMemoryObjectStorage(),
        max_decoded_table_bytes=10_000_000,
        expired_links=(expired_link,),
        now_utc=_T1,
        clock=lambda: _T1,
    )
    assert handled == 1
    assert mdm_egress.deliveries == []
    assert job_repo.slices["ig_slc_r1"].status is ExtractionSliceStatus.FAILED
    assert job_repo.slices["ig_slc_r1"].last_error_code == "PARTIAL_SLA_POLICY_FAIL"
    assert job_repo.slices["ig_slc_t1"].last_error_code == "SLA_TIMEOUT"
    assert job_repo.jobs[job.id].status is ExtractionJobStatus.FAILED
