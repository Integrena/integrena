"""Step 1 (MDM -> HES) slice planning, Claim-Check shard loading, and per-HES dispatch."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from datetime import datetime

import structlog
from temporalio import activity

from connectors.runtime.outbound import (
    HesConnectorRegistry,
    HesSliceDispatchSpec,
    MdmEgressRegistry,
)
from correlation import AsyncLinkSpec, WorkflowLinkRepositoryPort, register_waiting_links
from energy.domain.catalog import EnergyWorkflowType
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    DeliveryMode,
    EnergyEntity,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    MeterHesBindingRepositoryPort,
)
from energy.domain.rules import (
    encode_extract_link_secondary_key,
    manifest_uri_for,
    slice_plan_manifest_uri_for,
    split_time_windows,
    unmapped_uri_for,
)
from energy.use_cases.bulk_ami_extract.workflow import (
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
    VendorShardRangeDto,
)
from seedwork import (
    TRACE_ID_PREFIX,
    ConflictError,
    NotFoundError,
    generate_id,
    parse_aware_iso_utc,
)
from storage import (
    ObjectStoragePort,
    get_json_object_shard,
    get_json_string_list,
    put_json_manifest,
)
from strace import (
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    upsert_trace_record_links_best_effort,
)
from temporal import (
    raise_temporal_non_retryable_error,
    safe_heartbeat,
    validate_temporal_payload_size,
)
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_ASSET_LOOKUP_CHUNK_SIZE = 1_000
_SLICE_SHARD_SIZE = 500


def _require_aware_iso_utc(raw: str, *, field_name: str) -> datetime:
    res = parse_aware_iso_utc(raw, field_name=field_name)
    if res.is_err:
        raise_temporal_for_domain_error(res.unwrap_err())
    return res.unwrap()


def _validate_planned_mdm_system(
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


def _build_vendor_shards(
    vendor_slices_map: Mapping[str, Sequence[PlannedSliceDto]],
    *,
    shard_size: int = _SLICE_SHARD_SIZE,
) -> list[VendorShardRangeDto]:
    shards: list[VendorShardRangeDto] = []
    for vendor, slices in sorted(vendor_slices_map.items()):
        for start in range(0, len(slices), shard_size):
            shards.append(
                VendorShardRangeDto(
                    hes_vendor=vendor,
                    start_index=start,
                    slice_count=min(shard_size, len(slices) - start),
                )
            )
    return shards


async def _persist_slice_plan(
    *,
    object_storage: ObjectStoragePort,
    job_id: str,
    vendor_slices_map: Mapping[str, Sequence[PlannedSliceDto]],
) -> str:
    uri = slice_plan_manifest_uri_for(job_id)
    serialized = {
        vendor: [asdict(slc) for slc in slices]
        for vendor, slices in sorted(vendor_slices_map.items())
    }
    put_res = await put_json_manifest(object_storage, uri=uri, payload=serialized)
    if put_res.is_err:
        raise_temporal_for_domain_error(put_res.unwrap_err())
    return uri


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
        unmapped_res = await get_json_string_list(
            object_storage,
            uri=candidate_unmapped_uri,
            error_code="INVALID_METER_MANIFEST",
            label="Meter serial manifest",
        )
        if unmapped_res.is_err:
            raise_temporal_for_domain_error(unmapped_res.unwrap_err())
        unmapped_count = len(unmapped_res.unwrap())

    slice_manifest_uri = (
        await _persist_slice_plan(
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
        vendor_shards=_build_vendor_shards(vendor_map),
        trace_id=existing_job.trace_id,
    )


async def plan_hes_extract_slices(
    cmd: MdmExtractWorkflowInput,
    *,
    hes_binding_repo: MeterHesBindingRepositoryPort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    object_storage: ObjectStoragePort,
    mdm_registry: MdmEgressRegistry,
    allowed_mdm_systems: frozenset[str] | None,
    workflow_link_repo: WorkflowLinkRepositoryPort | None,
    clock: Callable[[], datetime],
) -> MultiHesSlicePlanDto:
    """Idempotently plan SCD-2 HES slices, register WorkflowLinks, and write S3 Claim-Check."""
    clean_corr = cmd.correlation_id.strip()
    requested_by_system = cmd.requested_by_system.strip().lower()
    _validate_planned_mdm_system(
        requested_by_system,
        allowed_mdm_systems=allowed_mdm_systems,
        mdm_registry=mdm_registry,
    )

    range_start_utc = _require_aware_iso_utc(cmd.range_start_iso, field_name="range_start_iso")
    range_end_utc = _require_aware_iso_utc(cmd.range_end_iso, field_name="range_end_iso")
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

    if cmd.meter_serials_uri and cmd.meter_serials_uri.strip():
        serials_res = await get_json_string_list(
            object_storage,
            uri=cmd.meter_serials_uri.strip(),
            error_code="INVALID_METER_MANIFEST",
            label="Meter serial manifest",
        )
        if serials_res.is_err:
            raise_temporal_for_domain_error(serials_res.unwrap_err())
        raw_serials = serials_res.unwrap()
    else:
        raw_serials = list(cmd.meter_serials)
    all_serials = sorted({s.strip() for s in raw_serials if s and s.strip()})

    grouped_serials: dict[tuple[str, str], list[str]] = defaultdict(list)
    unmapped: list[str] = []
    for offset in range(0, len(all_serials), _ASSET_LOOKUP_CHUNK_SIZE):
        chunk = all_serials[offset : offset + _ASSET_LOOKUP_CHUNK_SIZE]
        safe_heartbeat(f"resolved:{offset}/{len(all_serials)}")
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
    trace_id = (
        (existing_job.trace_id if existing_job is not None else None)
        or (cmd.trace_id.strip() if cmd.trace_id and cmd.trace_id.strip() else None)
        or generate_id(TRACE_ID_PREFIX)
    )

    endpoint_uris: dict[tuple[str, str], str] = {}
    for (hes_vendor, hes_endpoint_key), serials in sorted(grouped_serials.items()):
        uri = manifest_uri_for(job_id, hes_vendor, hes_endpoint_key)
        put_res = await put_json_manifest(object_storage, uri=uri, payload=sorted(serials))
        if put_res.is_err:
            raise_temporal_for_domain_error(put_res.unwrap_err())
        endpoint_uris[(hes_vendor, hes_endpoint_key)] = uri

    unmapped_uri: str | None = None
    if unmapped:
        unmapped_uri = unmapped_uri_for(job_id)
        put_unmapped = await put_json_manifest(
            object_storage, uri=unmapped_uri, payload=sorted(unmapped)
        )
        if put_unmapped.is_err:
            raise_temporal_for_domain_error(put_unmapped.unwrap_err())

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
        await _persist_slice_plan(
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
        vendor_shards=_build_vendor_shards(vendor_slices_map),
        trace_id=trace_id,
    )

    size_res = validate_temporal_payload_size(plan)
    if size_res.is_err:
        raise_temporal_for_domain_error(size_res.unwrap_err())

    now_utc = clock()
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
            created_at_utc=now_utc,
            trace_id=trace_id,
        )
        save_job_res = await extraction_job_repo.save_job(job)
        if save_job_res.is_err:
            raise_temporal_for_domain_error(save_job_res.unwrap_err())

    if domain_slices:
        save_slices_res = await extraction_job_repo.save_slices(domain_slices)
        if save_slices_res.is_err:
            raise_temporal_for_domain_error(save_slices_res.unwrap_err())

        secondary_key = encode_extract_link_secondary_key(job_id, cmd.partial_sla_policy)
        link_res = await register_waiting_links(
            workflow_link_repo,
            module_name=ENERGY_MODULE_NAME,
            parent_workflow_id=workflow_id,
            parent_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT.value,
            child_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
            specs=tuple(
                AsyncLinkSpec(
                    correlation_key=slc.id,
                    secondary_key=secondary_key,
                    item_label=f"{slc.hes_vendor}:{slc.hes_endpoint_key}",
                    waiting_on_label=f"HES {slc.hes_vendor}",
                    vendor=slc.hes_vendor,
                )
                for slc in domain_slices
            ),
            now_utc=now_utc,
            root_trace_id=trace_id,
            sla_timeout_seconds=cmd.sla_timeout_seconds,
        )
        if link_res.is_err:
            raise_temporal_for_domain_error(link_res.unwrap_err())

    logger.info(
        "mdm_extract_slices_planned",
        job_id=job_id,
        trace_id=trace_id,
        correlation_id=clean_corr,
        requested_by_system=requested_by_system,
        vendor_count=len(vendor_slices_map),
        slice_count=len(domain_slices),
        unmapped_count=len(unmapped),
    )
    return plan


async def load_hes_extract_slice_shard(
    req: LoadSliceShardRequestDto,
    *,
    object_storage: ObjectStoragePort,
) -> list[PlannedSliceDto]:
    """Load one bounded PlannedSliceDto shard from the Claim-Check S3 slice manifest."""
    shard_res = await get_json_object_shard(
        object_storage,
        uri=req.manifest_uri,
        group_key=req.hes_vendor,
        start_index=req.start_index,
        count=req.slice_count,
        manifest_error_code="INVALID_SLICE_MANIFEST",
        range_error_code="INVALID_SLICE_SHARD_RANGE",
    )
    if shard_res.is_err:
        raise_temporal_for_domain_error(shard_res.unwrap_err())
    result: list[PlannedSliceDto] = []
    for item in shard_res.unwrap():
        try:
            raw_count = item["meter_count"]
            if isinstance(raw_count, bool) or not isinstance(raw_count, (int, str)):
                raise ValueError("meter_count must be an integer")
            result.append(
                PlannedSliceDto(
                    slice_id=str(item["slice_id"]),
                    job_id=str(item["job_id"]),
                    hes_vendor=str(item["hes_vendor"]),
                    hes_endpoint_key=str(item["hes_endpoint_key"]),
                    slice_start_iso=str(item["slice_start_iso"]),
                    slice_end_iso=str(item["slice_end_iso"]),
                    meter_serials_uri=str(item["meter_serials_uri"]),
                    meter_count=int(raw_count),
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise_temporal_non_retryable_error(
                code="INVALID_SLICE_MANIFEST",
                message=f"Malformed PlannedSliceDto entry in slice manifest: {exc}",
            )
    return result


async def dispatch_hes_extract_slice(
    req: DispatchSliceRequestDto,
    *,
    hes_registry: HesConnectorRegistry,
    object_storage: ObjectStoragePort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None,
    clock: Callable[[], datetime],
) -> DispatchSliceResultDto:
    """Load Claim-Check meter serials from storage, dispatch to HES, and mark DISPATCHED."""
    connector_res = hes_registry.resolve(req.slice.hes_vendor)
    if connector_res.is_err:
        raise_temporal_for_domain_error(connector_res.unwrap_err())

    serials_res = await get_json_string_list(
        object_storage,
        uri=req.slice.meter_serials_uri,
        error_code="INVALID_METER_MANIFEST",
        label="Meter serial manifest",
    )
    if serials_res.is_err:
        raise_temporal_for_domain_error(serials_res.unwrap_err())
    meter_serials = tuple(serials_res.unwrap())
    if not meter_serials:
        raise_temporal_non_retryable_error(
            code="INVALID_METER_MANIFEST",
            message=f"Meter manifest '{req.slice.meter_serials_uri}' contains zero serials.",
        )

    spec = HesSliceDispatchSpec(
        slice_id=req.slice.slice_id,
        job_id=req.slice.job_id,
        correlation_id=req.correlation_id,
        hes_vendor=req.slice.hes_vendor,
        hes_endpoint_key=req.slice.hes_endpoint_key,
        meter_serials=meter_serials,
        range_start_utc=_require_aware_iso_utc(
            req.slice.slice_start_iso, field_name="slice_start_iso"
        ),
        range_end_utc=_require_aware_iso_utc(req.slice.slice_end_iso, field_name="slice_end_iso"),
        callback_url=req.callback_url,
        idempotency_key=f"hes:extract:{req.correlation_id}:{req.slice.slice_id}",
        entity_type=EnergyEntity.EXTRACTION_SLICE.value,
        contains_pii=False,
    )
    safe_heartbeat(f"dispatch_hes:{req.slice.slice_id}")

    dispatch_res = await connector_res.unwrap().dispatch_interval_extract(spec)
    if dispatch_res.is_err:
        raise_temporal_for_domain_error(dispatch_res.unwrap_err())
    ack = dispatch_res.unwrap()

    update_res = await extraction_job_repo.update_slice_status(
        slice_id=req.slice.slice_id,
        status=ExtractionSliceStatus.DISPATCHED,
        updated_at_utc=clock(),
    )
    if update_res.is_err and not isinstance(update_res.unwrap_err(), ConflictError):
        raise_temporal_for_domain_error(update_res.unwrap_err())

    effective_trace = (req.trace_id or "").strip() or req.correlation_id.strip()
    if effective_trace:
        await upsert_trace_record_links_best_effort(
            trace_record_link_repo,
            (
                TraceRecordLink.create(
                    trace_id=effective_trace,
                    entity_key=EnergyEntity.INTERVAL_READINGS.explorer_key,
                    record_id=req.slice.slice_id,
                    display_key=f"{req.slice.hes_vendor}:{req.slice.hes_endpoint_key}",
                    secondary_key=req.slice.job_id,
                    summary=f"{req.slice.meter_count} meters dispatched",
                    status=ExtractionSliceStatus.DISPATCHED.value,
                    created_at_utc=clock(),
                ),
            ),
            log_event="bulk_ami_trace_record_links_upsert_failed",
            context={"trace_id": effective_trace, "slice_id": req.slice.slice_id},
        )

    return DispatchSliceResultDto(
        slice_id=req.slice.slice_id,
        hes_vendor=req.slice.hes_vendor,
        external_request_id=ack.external_request_id,
        delivery_ledger_id=ack.delivery_ledger_id or "",
    )


__all__ = [
    "dispatch_hes_extract_slice",
    "load_hes_extract_slice_shard",
    "plan_hes_extract_slices",
]
