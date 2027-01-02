"""Unit tests for MdmExtractActivities multi-MDM routing, allowlist, and immutability."""

from __future__ import annotations

import hashlib

import pytest
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from energy.domain.models import MeterHesBinding
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.contracts import (
    ConsolidatedDeliverRequestDto,
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
    SliceDeliverRequestDto,
)

from ._fakes import (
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


@pytest.mark.unit
async def test_mdm_extract_activities_reject_unregistered_mdm_system_at_plan_time() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-unknown-mdm",
                requested_by_system="sap_isu",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_MDM_SYSTEM"
    assert "[Remediation:" in str(exc.value)
    assert binding_repo.batch_lookup_calls == 0
    assert job_repo.jobs == {}


@pytest.mark.unit
async def test_mdm_extract_activities_routes_silver_delivery_to_requested_mdm() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "itron", "itron-west")])
    job_repo = InMemoryExtractionJobRepo()
    silver = b"PAR1-itron-ee-batch"
    sha = hashlib.sha256(silver).hexdigest()
    storage = InMemoryObjectStorage({"silver/iee.parquet": silver})
    oracle_mdm = FakeMdmEgress("oracle_mdm")
    itron_ee = FakeMdmEgress("itron_ee")
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=storage,
        mdm_registry=MdmEgressRegistry((oracle_mdm, itron_ee)),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-iee-1",
            requested_by_system="itron_ee",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    assert plan.slice_manifest_uri is not None
    loaded = await acts.load_hes_extract_slice_shard(
        LoadSliceShardRequestDto(
            manifest_uri=plan.slice_manifest_uri,
            hes_vendor=plan.vendor_shards[0].hes_vendor,
            start_index=plan.vendor_shards[0].start_index,
            slice_count=plan.vendor_shards[0].slice_count,
        )
    )
    res = await acts.deliver_silver_slice_to_mdm(
        SliceDeliverRequestDto(
            correlation_id="corr-iee-1",
            requested_by_system="itron_ee",
            slice_id=loaded[0].slice_id,
            batch_id="ig_bat_iee_1",
            silver_uri="silver/iee.parquet",
            record_count=24,
            payload_sha256=sha,
            hes_vendor="itron",
        )
    )
    assert res.delivered is True
    assert len(itron_ee.deliveries) == 1
    assert itron_ee.deliveries[0][0].startswith("mdm:extract:itron_ee:")
    assert oracle_mdm.deliveries == []


@pytest.mark.unit
async def test_mdm_extract_activities_supports_least_privilege_allowed_mdm_systems() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    # default-tier pod mounts zero MDM egress credentials; validates against allowlist only.
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry(),
        allowed_mdm_systems=("oracle_mdm",),
    )
    plan = await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-lp-1",
            requested_by_system="ORACLE_MDM",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    assert len(plan.vendor_shards) == 1
    assert plan.slice_manifest_uri is not None

    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-lp-2",
                requested_by_system="itron_ee",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_MDM_SYSTEM"
    assert "[Remediation:" in str(exc.value)


@pytest.mark.unit
async def test_mdm_extract_activities_reject_changed_mdm_system_on_retry() -> None:
    binding_repo = InMemoryMeterHesBindingRepo([_make_binding("M-1", "landis_gyr", "lg-east")])
    job_repo = InMemoryExtractionJobRepo()
    acts = MdmExtractActivities(
        hes_binding_repo=binding_repo,
        extraction_job_repo=job_repo,
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"), FakeMdmEgress("itron_ee"))),
    )
    await acts.resolve_and_plan_hes_slices(
        MdmExtractWorkflowInput(
            correlation_id="corr-immutable-mdm",
            requested_by_system="oracle_mdm",
            range_start_iso="2026-06-01T00:00:00+00:00",
            range_end_iso="2026-06-02T00:00:00+00:00",
            meter_serials=["M-1"],
        )
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.resolve_and_plan_hes_slices(
            MdmExtractWorkflowInput(
                correlation_id="corr-immutable-mdm",
                requested_by_system="itron_ee",
                range_start_iso="2026-06-01T00:00:00+00:00",
                range_end_iso="2026-06-02T00:00:00+00:00",
                meter_serials=["M-1"],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "IMMUTABLE_EXTRACTION_JOB_FIELD"


@pytest.mark.unit
async def test_mdm_extract_consolidated_delivery_fails_fast_for_unknown_mdm() -> None:
    acts = MdmExtractActivities(
        hes_binding_repo=InMemoryMeterHesBindingRepo(),
        extraction_job_repo=InMemoryExtractionJobRepo(),
        hes_registry=HesConnectorRegistry(),
        object_storage=InMemoryObjectStorage(),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress("oracle_mdm"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.deliver_consolidated_batches_to_mdm(
            ConsolidatedDeliverRequestDto(
                correlation_id="corr-consol-bad-mdm",
                requested_by_system="sap_isu",
                job_id="ig_job_1",
                batches=[],
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_MDM_SYSTEM"
    assert "[Remediation:" in str(exc.value)


@pytest.mark.unit
def test_mdm_extract_activities_reject_invalid_allowed_mdm_systems_config() -> None:
    with pytest.raises(TypeError, match="bare str"):
        MdmExtractActivities(
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            extraction_job_repo=InMemoryExtractionJobRepo(),
            hes_registry=HesConnectorRegistry(),
            object_storage=InMemoryObjectStorage(),
            mdm_registry=MdmEgressRegistry(),
            allowed_mdm_systems="oracle_mdm",
        )
    with pytest.raises(ValueError, match="at least one non-blank"):
        MdmExtractActivities(
            hes_binding_repo=InMemoryMeterHesBindingRepo(),
            extraction_job_repo=InMemoryExtractionJobRepo(),
            hes_registry=HesConnectorRegistry(),
            object_storage=InMemoryObjectStorage(),
            mdm_registry=MdmEgressRegistry(),
            allowed_mdm_systems=("   ",),
        )
