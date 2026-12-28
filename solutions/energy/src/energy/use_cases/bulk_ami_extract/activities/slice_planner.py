"""Serial resolution, time-window partitioning, and idempotent ExtractionSlice planning."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from datetime import datetime

import structlog
from temporalio import activity

from connectors.runtime.outbound import MdmEgressRegistry
from energy.domain.models import (
    DeliveryMode,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    MeterHesBindingRepositoryPort,
)
from energy.use_cases.bulk_ami_extract.activities.manifest_store import (
    build_vendor_shards,
    load_input_serials,
    manifest_uri_for,
    parse_aware_iso_utc,
    parse_serial_list_bytes,
    persist_endpoint_manifests,
    persist_slice_plan_manifest,
    split_time_windows,
    unmapped_uri_for,
)
from energy.use_cases.bulk_ami_extract.contracts import (
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
)
from seedwork import NotFoundError, generate_id
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error, validate_temporal_payload_size
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_ASSET_LOOKUP_CHUNK_SIZE = 1000


def validate_planned_mdm_system(
    requested_by_system: str,
    *,
    allowed_mdm_systems: frozenset[str] | None,
    mdm_registry: MdmEgressRegistry,
) -> None:
    if allowed_mdm_systems is not None:
        if requested_by_system not in allowed_mdm_systems:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="UNSUPPORTED_MDM_SYSTEM",
                    message=(
                        f"MDM system '{requested_by_system}' is not in the configured "
                        "allowed_mdm_systems allowlist."
                    ),
                    remediation_hint=(
                        "Add the MDM system to allowed_mdm_systems on the default tier worker "
                        "and register its MdmEgressPort adapter in MdmEgressRegistry on batch."
                    ),
                )
            )
        return
    mdm_check = mdm_registry.resolve(requested_by_system)
    if mdm_check.is_err:
        raise_temporal_for_domain_error(mdm_check.unwrap_err())


async def _rebuild_existing_plan(
    *,
    existing_job: ExtractionJob,
    clean_corr: str,
    extraction_job_repo: ExtractionJobRepositoryPort,
    object_storage: ObjectStoragePort,
) -> MultiHesSlicePlanDto | None:
    existing_slices = await extraction_job_repo.list_slices_by_job_id(existing_job.id)
    if not existing_slices and existing_job.total_slices != 0:
        return None
    vendor_map: dict[str, list[PlannedSliceDto]] = defaultdict(list)
    for slc in existing_slices:
        vendor_map[slc.hes_vendor].append(
            PlannedSliceDto(
                slice_id=slc.id,
                job_id=slc.job_id,
                hes_vendor=slc.hes_vendor,
                hes_endpoint_key=slc.hes_endpoint_key,
                slice_start_iso=slc.slice_start_utc.isoformat(),
                slice_end_iso=slc.slice_end_utc.isoformat(),
                meter_serials_uri=manifest_uri_for(
                    slc.job_id, slc.hes_vendor, slc.hes_endpoint_key
                ),
                meter_count=slc.meter_count,
            )
        )
    unmapped_count = 0
    candidate_unmapped_uri = unmapped_uri_for(existing_job.id)
    exists_res = await object_storage.exists(candidate_unmapped_uri)
    if exists_res.is_err:
        raise_temporal_for_domain_error(exists_res.unwrap_err())
    unmapped_uri: str | None = None
    if exists_res.unwrap():
        unmapped_uri = candidate_unmapped_uri
        unmapped_blob = await object_storage.get_bytes(candidate_unmapped_uri)
        if unmapped_blob.is_err:
            raise_temporal_for_domain_error(unmapped_blob.unwrap_err())
        unmapped_count = len(parse_serial_list_bytes(unmapped_blob.unwrap()))
    slice_manifest_uri = (
        await persist_slice_plan_manifest(
            object_storage=object_storage,
            job_id=existing_job.id,
            vendor_slices_map=vendor_map,
        )
        if vendor_map
        else None
    )
    return MultiHesSlicePlanDto(
        job_id=existing_job.id,
        correlation_id=clean_corr,
        unmapped_meter_count=unmapped_count,
        unmapped_meter_serials_uri=unmapped_uri,
        slice_manifest_uri=slice_manifest_uri,
        vendor_shards=build_vendor_shards(vendor_map),
    )


async def plan_hes_slices(
    cmd: MdmExtractWorkflowInput,
    *,
    hes_binding_repo: MeterHesBindingRepositoryPort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    object_storage: ObjectStoragePort,
    mdm_registry: MdmEgressRegistry,
    allowed_mdm_systems: frozenset[str] | None,
    clock: Callable[[], datetime],
) -> MultiHesSlicePlanDto:
    """Idempotently plan SCD-2 HES slices using Claim-Check meter manifests (2 MiB safe)."""
    clean_corr = cmd.correlation_id.strip()
    requested_by_system = cmd.requested_by_system.strip().lower()
    validate_planned_mdm_system(
        requested_by_system,
        allowed_mdm_systems=allowed_mdm_systems,
        mdm_registry=mdm_registry,
    )

    range_start_utc = parse_aware_iso_utc(cmd.range_start_iso, field_name="range_start_iso")
    range_end_utc = parse_aware_iso_utc(cmd.range_end_iso, field_name="range_end_iso")
    if range_end_utc <= range_start_utc:
        raise_temporal_non_retryable_error(
            code="INVALID_TIME_RANGE",
            message="range_end_iso must be strictly greater than range_start_iso.",
        )

    try:
        delivery_mode = DeliveryMode(cmd.delivery_mode)
    except ValueError:
        raise_temporal_non_retryable_error(
            code="INVALID_DELIVERY_MODE",
            message=f"Unsupported delivery_mode '{cmd.delivery_mode}'.",
        )

    workflow_id = (
        (activity.info().workflow_id or f"mdm-extract:{clean_corr}")
        if activity.in_activity()
        else f"mdm-extract:{clean_corr}"
    )

    existing_job = await extraction_job_repo.get_job_by_correlation_id(clean_corr)
    if existing_job is not None:
        if existing_job.temporal_workflow_id != workflow_id:
            raise_temporal_non_retryable_error(
                code="DUPLICATE_EXTRACTION_JOB",
                message=(
                    f"ExtractionJob correlation_id='{clean_corr}' is already owned by "
                    f"workflow '{existing_job.temporal_workflow_id}'."
                ),
            )
        if existing_job.requested_by_system.strip().lower() != requested_by_system:
            raise_temporal_non_retryable_error(
                code="IMMUTABLE_EXTRACTION_JOB_FIELD",
                message=(
                    f"ExtractionJob correlation_id='{clean_corr}' is bound to MDM system "
                    f"'{existing_job.requested_by_system}', not '{requested_by_system}'."
                ),
            )
        reused = await _rebuild_existing_plan(
            existing_job=existing_job,
            clean_corr=clean_corr,
            extraction_job_repo=extraction_job_repo,
            object_storage=object_storage,
        )
        if reused is not None:
            return reused

    all_serials = await load_input_serials(cmd, object_storage)
    grouped_serials: dict[tuple[str, str], list[str]] = defaultdict(list)
    unmapped: list[str] = []

    for offset in range(0, len(all_serials), _ASSET_LOOKUP_CHUNK_SIZE):
        chunk = all_serials[offset : offset + _ASSET_LOOKUP_CHUNK_SIZE]
        if activity.in_activity():
            activity.heartbeat(f"resolved:{offset}/{len(all_serials)}")
        found_bindings = await hes_binding_repo.get_by_serials(chunk)
        for serial in chunk:
            binding = found_bindings.get(serial)
            if binding is None:
                unmapped.append(serial)
                continue
            grouped_serials[
                (binding.hes_vendor.strip().lower(), binding.hes_endpoint_key.strip())
            ].append(serial)

    windows = split_time_windows(
        range_start_utc, range_end_utc, window_hours=cmd.slice_window_hours
    )
    job_id = (
        existing_job.id if existing_job is not None else generate_id(EnergyIdPrefix.EXTRACTION_JOB)
    )
    endpoint_uris, unmapped_uri = await persist_endpoint_manifests(
        object_storage=object_storage,
        job_id=job_id,
        grouped_serials=grouped_serials,
        unmapped=unmapped,
    )

    vendor_slices_map: dict[str, list[PlannedSliceDto]] = defaultdict(list)
    domain_slices: list[ExtractionSlice] = []
    for (hes_vendor, hes_endpoint_key), serials in sorted(grouped_serials.items()):
        manifest_uri = endpoint_uris[(hes_vendor, hes_endpoint_key)]
        meter_count = len(serials)
        for win_start, win_end in windows:
            slice_id = generate_id(EnergyIdPrefix.EXTRACTION_SLICE)
            vendor_slices_map[hes_vendor].append(
                PlannedSliceDto(
                    slice_id=slice_id,
                    job_id=job_id,
                    hes_vendor=hes_vendor,
                    hes_endpoint_key=hes_endpoint_key,
                    slice_start_iso=win_start.isoformat(),
                    slice_end_iso=win_end.isoformat(),
                    meter_serials_uri=manifest_uri,
                    meter_count=meter_count,
                )
            )
            domain_slices.append(
                ExtractionSlice(
                    id=slice_id,
                    job_id=job_id,
                    hes_vendor=hes_vendor,
                    hes_endpoint_key=hes_endpoint_key,
                    slice_start_utc=win_start,
                    slice_end_utc=win_end,
                    meter_count=meter_count,
                    status=ExtractionSliceStatus.PENDING,
                )
            )

    slice_manifest_uri = (
        await persist_slice_plan_manifest(
            object_storage=object_storage,
            job_id=job_id,
            vendor_slices_map=vendor_slices_map,
        )
        if vendor_slices_map
        else None
    )
    plan = MultiHesSlicePlanDto(
        job_id=job_id,
        correlation_id=clean_corr,
        unmapped_meter_count=len(unmapped),
        unmapped_meter_serials_uri=unmapped_uri,
        slice_manifest_uri=slice_manifest_uri,
        vendor_shards=build_vendor_shards(vendor_slices_map),
    )

    size_res = validate_temporal_payload_size(plan)
    if size_res.is_err:
        raise_temporal_for_domain_error(size_res.unwrap_err())

    if existing_job is None:
        job = ExtractionJob(
            id=job_id,
            correlation_id=clean_corr,
            temporal_workflow_id=workflow_id,
            requested_by_system=requested_by_system,
            range_start_utc=range_start_utc,
            range_end_utc=range_end_utc,
            delivery_mode=delivery_mode,
            total_slices=len(domain_slices),
            completed_slices=0,
            failed_slices=0,
            status=ExtractionJobStatus.RUNNING,
            created_at_utc=clock(),
        )
        save_job_res = await extraction_job_repo.save_job(job)
        if save_job_res.is_err:
            raise_temporal_for_domain_error(save_job_res.unwrap_err())

    if domain_slices:
        save_slices_res = await extraction_job_repo.save_slices(domain_slices)
        if save_slices_res.is_err:
            raise_temporal_for_domain_error(save_slices_res.unwrap_err())

    logger.info(
        "mdm_extract_slices_planned",
        job_id=job_id,
        correlation_id=clean_corr,
        requested_by_system=requested_by_system,
        vendor_count=len(vendor_slices_map),
        slice_count=len(domain_slices),
        unmapped_count=len(unmapped),
    )
    return plan
