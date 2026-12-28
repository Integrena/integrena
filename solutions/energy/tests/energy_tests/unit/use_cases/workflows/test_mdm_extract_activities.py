"""Unit tests for MdmExtractActivities and activity DomainError-to-ApplicationError mapping."""

from __future__ import annotations

import hashlib
import json
from datetime import timedelta

import pytest
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from energy.domain.models import (
    ExtractionSliceStatus,
    MeterHesBinding,
)
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.contracts import (
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    FinalizeExtractJobRequestDto,
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
    SliceBatchReadySignal,
)
from seedwork import PayloadTooLargeError, RateLimitedError, TransientError, ValidationError
from temporal.errors import raise_temporal_for_domain_error

from ._fakes import (
    FakeHesConnector,
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryMeterHesBindingRepo,
    InMemoryObjectStorage,
)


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
async def test_mdm_extract_activities_plan_is_idempotent_on_retry() -> None:
    binding_repo = InMemoryMeterHesBindingRepo(
        [
            _make_binding("M-1", "landis_gyr", "lg-east"),
            _make_binding("M-2", "itron", "itron-west"),
        ]
    )
    job_repo = InMemoryExtractionJobRepo()
    storage = InMemoryObjectStorage(
        {"manifests/input/corr-idem.json": json.dumps(["M-1", "M-2", "M-UNMAPPED"]).encode("utf-8")}
    )
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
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
    assert len(job_repo.jobs) == 1
    assert len(job_repo.slices) == 2
    assert second_plan.unmapped_meter_count == 1
    assert second_plan.unmapped_meter_serials_uri is not None
    assert binding_repo.batch_lookup_calls == 1


@pytest.mark.unit
async def test_mdm_extract_finalize_marks_failed_slices_in_repository() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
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
    await acts.finalize_extraction_job(
        FinalizeExtractJobRequestDto(
            job_id=plan.job_id,
            correlation_id="corr-fin-fail",
            total_slices=1,
            completed_slices=0,
            failed_slices=0,
            timed_out_slices=1,
            failed_slice_ids=[slice_id],
        )
    )
    assert job_repo.slices[slice_id].status is ExtractionSliceStatus.FAILED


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
            DispatchSliceRequestDto(correlation_id="corr-unit-disp", slice=slc)
        )
        assert disp.slice_id == slc.slice_id

    # Consolidated delivery isolates non-retryable rejection on batch 2 without failing batch 1
    results = await acts.deliver_consolidated_batches_to_mdm(
        ConsolidatedDeliverRequestDto(
            correlation_id="corr-unit-disp",
            requested_by_system="oracle_mdm",
            job_id=plan.job_id,
            batches=[
                SliceBatchReadySignal(
                    slice_id=slices[0].slice_id,
                    batch_id="ig_bat_good",
                    silver_uri="silver/good.parquet",
                    record_count=10,
                    payload_sha256=sha,
                    hes_vendor=slices[0].hes_vendor,
                ),
                SliceBatchReadySignal(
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
