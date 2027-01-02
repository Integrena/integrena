"""Step 2 (HES -> MDM) response correlation, Silver delivery, reconciliation, & SLA expiry."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

import structlog
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import BatchDeliveryMetadata, MdmEgressRegistry
from correlation import WorkflowLink, WorkflowLinkRepositoryPort, bind_step2_link
from energy.domain.catalog import EnergyWorkflowType
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    BatchManifestRepositoryPort,
    DeliveryMode,
    EnergyEntity,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.domain.rules import (
    BatchCorrelationResolution,
    CorrelationTier,
    ExtractErrorCode,
    ExtractResponseAction,
    PartialSlaPolicy,
    decode_extract_link_secondary_key,
    disambiguate_exact_boundary,
    mdm_delivery_idempotency_key,
    slice_overlaps_window,
)
from energy.use_cases.bulk_ami_extract.workflow import (
    ConsolidatedDeliverRequestDto,
    MdmExtractResponseWorkflowInput,
    ReadySliceBatchDto,
    ReconcileExtractJobRequestDto,
    RecordExtractResponseRequestDto,
    RecordExtractResponseResultDto,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
)
from seedwork import ConflictError
from storage import ObjectStoragePort, read_bounded_bytes
from strace import (
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    upsert_trace_record_links_best_effort,
)
from temporal import raise_temporal_non_retryable_error, safe_heartbeat
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_OPEN_SLICE_STATUSES: frozenset[ExtractionSliceStatus] = frozenset(
    {ExtractionSliceStatus.PENDING, ExtractionSliceStatus.DISPATCHED}
)


async def deliver_silver_slice(
    req: SliceDeliverRequestDto,
    *,
    mdm_registry: MdmEgressRegistry,
    object_storage: ObjectStoragePort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    max_decoded_table_bytes: int,
    clock: Callable[[], datetime],
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
) -> SliceDeliverResultDto:
    """Fetch normalized Silver bytes within RAM budget, emit heartbeats, and deliver to MDM."""
    mdm_res = mdm_registry.resolve(req.requested_by_system)
    if mdm_res.is_err:
        raise_temporal_for_domain_error(mdm_res.unwrap_err())

    safe_heartbeat(f"fetch_silver:{req.slice_id}")

    payload_res = await read_bounded_bytes(
        object_storage,
        uri=req.silver_uri,
        max_bytes=max_decoded_table_bytes,
        too_large_code="SILVER_PAYLOAD_TOO_LARGE",
        label="Silver payload",
    )
    if payload_res.is_err:
        raise_temporal_for_domain_error(payload_res.unwrap_err())
    payload_bytes = payload_res.unwrap()

    safe_heartbeat(f"deliver_mdm:{req.slice_id}")

    metadata = BatchDeliveryMetadata(
        batch_id=req.batch_id,
        hes_vendor=req.hes_vendor,
        record_count=req.record_count,
        payload_sha256=req.payload_sha256,
        correlation_id=req.correlation_id,
        silver_uri=req.silver_uri,
        entity_type=EnergyEntity.BATCH.value,
        contains_pii=False,
    )
    deliver_res = await mdm_res.unwrap().deliver_silver_batch(
        payload_bytes=payload_bytes,
        idempotency_key=mdm_delivery_idempotency_key(
            req.requested_by_system, req.correlation_id, req.slice_id, req.batch_id
        ),
        metadata=metadata,
    )
    if deliver_res.is_err:
        raise_temporal_for_domain_error(deliver_res.unwrap_err())
    receipt = deliver_res.unwrap()

    update_res = await extraction_job_repo.update_slice_status(
        slice_id=req.slice_id,
        status=ExtractionSliceStatus.DELIVERED,
        batch_manifest_id=req.batch_id,
        updated_at_utc=clock(),
    )
    if update_res.is_err:
        raise_temporal_for_domain_error(update_res.unwrap_err())

    effective_trace = (req.trace_id or "").strip() or req.correlation_id.strip()
    if effective_trace:
        await upsert_trace_record_links_best_effort(
            trace_record_link_repo,
            (
                TraceRecordLink.create(
                    trace_id=effective_trace,
                    entity_key=EnergyEntity.INTERVAL_READINGS.explorer_key,
                    record_id=req.batch_id,
                    display_key=req.slice_id,
                    secondary_key=req.hes_vendor,
                    summary=f"{req.record_count} readings delivered to {req.requested_by_system}",
                    status=ExtractionSliceStatus.DELIVERED.value,
                    delivery_status=ExtractionSliceStatus.DELIVERED.value,
                    created_at_utc=clock(),
                ),
            ),
            log_event="bulk_ami_trace_record_links_upsert_failed",
            context={
                "trace_id": effective_trace,
                "slice_id": req.slice_id,
                "batch_id": req.batch_id,
            },
        )

    return SliceDeliverResultDto(
        slice_id=req.slice_id,
        batch_id=req.batch_id,
        delivery_ledger_id=receipt.delivery_ledger_id,
        external_ack_id=receipt.external_ack_id,
        delivered=True,
    )


async def deliver_consolidated_batches(
    req: ConsolidatedDeliverRequestDto,
    *,
    mdm_registry: MdmEgressRegistry,
    object_storage: ObjectStoragePort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    max_decoded_table_bytes: int,
    clock: Callable[[], datetime],
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
) -> list[SliceDeliverResultDto]:
    """Deliver all ready multi-HES Silver batches with heartbeats and per-batch isolation."""
    mdm_check = mdm_registry.resolve(req.requested_by_system)
    if mdm_check.is_err:
        raise_temporal_for_domain_error(mdm_check.unwrap_err())

    results: list[SliceDeliverResultDto] = []
    total = len(req.batches)
    for idx, batch in enumerate(req.batches):
        safe_heartbeat(f"consolidated:{idx}/{total}")
        try:
            res = await deliver_silver_slice(
                SliceDeliverRequestDto(
                    correlation_id=req.correlation_id,
                    requested_by_system=req.requested_by_system,
                    slice_id=batch.slice_id,
                    batch_id=batch.batch_id,
                    silver_uri=batch.silver_uri,
                    record_count=batch.record_count,
                    payload_sha256=batch.payload_sha256,
                    hes_vendor=batch.hes_vendor,
                    trace_id=req.trace_id,
                ),
                mdm_registry=mdm_registry,
                object_storage=object_storage,
                extraction_job_repo=extraction_job_repo,
                max_decoded_table_bytes=max_decoded_table_bytes,
                clock=clock,
                trace_record_link_repo=trace_record_link_repo,
            )
            results.append(res)
        except ApplicationError as exc:
            if not exc.non_retryable:
                raise
            logger.error(
                "consolidated_mdm_batch_rejected",
                correlation_id=req.correlation_id,
                requested_by_system=req.requested_by_system,
                slice_id=batch.slice_id,
                batch_id=batch.batch_id,
                error_type=exc.type,
                error=str(exc),
            )
            results.append(
                SliceDeliverResultDto(
                    slice_id=batch.slice_id,
                    batch_id=batch.batch_id,
                    delivery_ledger_id="",
                    external_ack_id=None,
                    delivered=False,
                )
            )
    return results


async def _fail_received_slices_for_partial_policy(
    *,
    received_slices: Sequence[ExtractionSlice],
    extraction_job_repo: ExtractionJobRepositoryPort,
    now_utc: datetime,
    raise_on_error: bool = True,
) -> None:
    for slc in received_slices:
        upd_res = await extraction_job_repo.update_slice_status(
            slice_id=slc.id,
            status=ExtractionSliceStatus.FAILED,
            error_code=ExtractErrorCode.PARTIAL_SLA_POLICY_FAIL.value,
            error_detail="Consolidated job failed due to FAIL_ON_PARTIAL policy.",
            updated_at_utc=now_utc,
        )
        if upd_res.is_err and not isinstance(upd_res.unwrap_err(), ConflictError):
            if raise_on_error:
                raise_temporal_for_domain_error(upd_res.unwrap_err())
            logger.error(
                "bulk_ami_extract_partial_sla_slice_fail_error",
                slice_id=slc.id,
                job_id=slc.job_id,
                error_code=upd_res.unwrap_err().code,
            )


async def _load_ready_slice_batches(
    *,
    received_slices: Sequence[ExtractionSlice],
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    current_slice_id: str | None = None,
    current_response: MdmExtractResponseWorkflowInput | None = None,
) -> list[ReadySliceBatchDto]:
    ready_batches: list[ReadySliceBatchDto] = []
    for slc in received_slices:
        if (
            current_slice_id is not None
            and slc.id == current_slice_id
            and current_response is not None
            and not current_response.failed
            and current_response.silver_uri
        ):
            ready_batches.append(
                ReadySliceBatchDto(
                    slice_id=slc.id,
                    batch_id=current_response.batch_id,
                    silver_uri=current_response.silver_uri,
                    record_count=current_response.record_count,
                    payload_sha256=current_response.payload_sha256,
                    hes_vendor=slc.hes_vendor,
                )
            )
            continue
        if batch_manifest_repo is not None and slc.batch_manifest_id:
            manifest = await batch_manifest_repo.get_by_id(slc.batch_manifest_id)
            if manifest is not None and manifest.silver_uri:
                ready_batches.append(
                    ReadySliceBatchDto(
                        slice_id=slc.id,
                        batch_id=manifest.id,
                        silver_uri=manifest.silver_uri,
                        record_count=manifest.valid_row_count,
                        payload_sha256=manifest.bronze_sha256,
                        hes_vendor=slc.hes_vendor,
                    )
                )
    return ready_batches


async def _settle_consolidated_response(
    *,
    job_id: str,
    current_slice_id: str,
    current_slice_status: str,
    resp: MdmExtractResponseWorkflowInput,
    partial_sla_policy: str,
    effective_trace: str | None,
    bound_link_id: str | None,
    extraction_job_repo: ExtractionJobRepositoryPort,
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    now_utc: datetime,
) -> RecordExtractResponseResultDto:
    rec_res = await extraction_job_repo.reconcile_job_from_slices(
        job_id=job_id, updated_at_utc=now_utc
    )
    if rec_res.is_err:
        raise_temporal_for_domain_error(rec_res.unwrap_err())
    reconciled_job, all_slices = rec_res.unwrap()
    if any(s.status in _OPEN_SLICE_STATUSES for s in all_slices):
        return RecordExtractResponseResultDto(
            job_id=reconciled_job.id,
            slice_id=current_slice_id,
            correlation_id=reconciled_job.correlation_id,
            requested_by_system=reconciled_job.requested_by_system,
            action=ExtractResponseAction.WAIT_FOR_SIBLINGS.value,
            job_status=reconciled_job.status.value,
            slice_status=current_slice_status,
            trace_id=effective_trace,
            workflow_link_id=bound_link_id,
        )

    received_slices = [s for s in all_slices if s.status is ExtractionSliceStatus.RECEIVED]
    has_failed = any(s.status is ExtractionSliceStatus.FAILED for s in all_slices)
    if (
        received_slices
        and has_failed
        and partial_sla_policy == PartialSlaPolicy.FAIL_ON_PARTIAL.value
    ):
        await _fail_received_slices_for_partial_policy(
            received_slices=received_slices,
            extraction_job_repo=extraction_job_repo,
            now_utc=now_utc,
        )
        final_rec = await extraction_job_repo.reconcile_job_from_slices(
            job_id=job_id, updated_at_utc=now_utc
        )
        if final_rec.is_err:
            raise_temporal_for_domain_error(final_rec.unwrap_err())
        final_job, _ = final_rec.unwrap()
        return RecordExtractResponseResultDto(
            job_id=final_job.id,
            slice_id=current_slice_id,
            correlation_id=final_job.correlation_id,
            requested_by_system=final_job.requested_by_system,
            action=ExtractResponseAction.NOOP.value,
            job_status=final_job.status.value,
            slice_status=ExtractionSliceStatus.FAILED.value,
            trace_id=effective_trace,
            workflow_link_id=bound_link_id,
        )

    ready_batches = await _load_ready_slice_batches(
        received_slices=received_slices,
        batch_manifest_repo=batch_manifest_repo,
        current_slice_id=current_slice_id,
        current_response=resp,
    )
    return RecordExtractResponseResultDto(
        job_id=reconciled_job.id,
        slice_id=current_slice_id,
        correlation_id=reconciled_job.correlation_id,
        requested_by_system=reconciled_job.requested_by_system,
        action=(
            ExtractResponseAction.DELIVER_CONSOLIDATED.value
            if ready_batches
            else ExtractResponseAction.NOOP.value
        ),
        job_status=reconciled_job.status.value,
        slice_status=current_slice_status,
        trace_id=effective_trace,
        consolidated_batches=ready_batches,
        workflow_link_id=bound_link_id,
    )


async def record_hes_extract_response(
    req: RecordExtractResponseRequestDto,
    *,
    extraction_job_repo: ExtractionJobRepositoryPort,
    workflow_link_repo: WorkflowLinkRepositoryPort | None,
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    clock: Callable[[], datetime],
) -> RecordExtractResponseResultDto:
    """Bind Step-2 WorkflowLink via Root-1 lifecycle, update slice, and compute delivery action."""
    resp = req.response
    now_utc = clock()
    slc = await extraction_job_repo.get_slice_by_id(resp.slice_id)
    if slc is None:
        raise_temporal_non_retryable_error(
            code="EXTRACTION_SLICE_NOT_FOUND",
            message=f"ExtractionSlice '{resp.slice_id}' does not exist.",
        )
    job = await extraction_job_repo.get_job_by_id(slc.job_id)
    if job is None:
        raise_temporal_non_retryable_error(
            code="EXTRACTION_JOB_NOT_FOUND",
            message=f"ExtractionJob '{slc.job_id}' does not exist.",
        )

    effective_trace = (resp.trace_id or "").strip() or (job.trace_id or "").strip() or None
    bound_link_id: str | None = None
    partial_sla_policy = PartialSlaPolicy.DELIVER_PARTIAL.value

    bind_res = await bind_step2_link(
        workflow_link_repo,
        module_name=ENERGY_MODULE_NAME,
        correlation_key=slc.id,
        child_workflow_id=req.child_workflow_id,
        child_workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
        child_trace_id=effective_trace,
        vendor=resp.hes_vendor.strip().lower(),
        now_utc=now_utc,
    )
    if bind_res.is_err:
        raise_temporal_for_domain_error(bind_res.unwrap_err())
    bound = bind_res.unwrap()
    if bound.suppressed:
        return RecordExtractResponseResultDto(
            job_id=job.id,
            slice_id=slc.id,
            correlation_id=job.correlation_id,
            requested_by_system=job.requested_by_system,
            action=ExtractResponseAction.NOOP.value,
            job_status=job.status.value,
            slice_status=slc.status.value,
            trace_id=effective_trace,
        )
    if bound.link is not None:
        bound_link_id = bound.link.id
        _, decoded_policy = decode_extract_link_secondary_key(bound.link.secondary_key)
        if decoded_policy:
            partial_sla_policy = decoded_policy

    if resp.failed:
        upd_fail = await extraction_job_repo.update_slice_status(
            slice_id=slc.id,
            status=ExtractionSliceStatus.FAILED,
            error_code=resp.error_code or ExtractErrorCode.HES_DROP_FAILED.value,
            error_detail=resp.error_detail or "HES reported extraction failure.",
            updated_at_utc=now_utc,
        )
        if upd_fail.is_err and not isinstance(upd_fail.unwrap_err(), ConflictError):
            raise_temporal_for_domain_error(upd_fail.unwrap_err())
        if job.delivery_mode is DeliveryMode.CONSOLIDATED:
            return await _settle_consolidated_response(
                job_id=job.id,
                current_slice_id=slc.id,
                current_slice_status=ExtractionSliceStatus.FAILED.value,
                resp=resp,
                partial_sla_policy=partial_sla_policy,
                effective_trace=effective_trace,
                bound_link_id=bound_link_id,
                extraction_job_repo=extraction_job_repo,
                batch_manifest_repo=batch_manifest_repo,
                now_utc=now_utc,
            )
        rec_res = await extraction_job_repo.reconcile_job_from_slices(
            job_id=job.id, updated_at_utc=now_utc
        )
        if rec_res.is_err:
            raise_temporal_for_domain_error(rec_res.unwrap_err())
        reconciled_job, _ = rec_res.unwrap()
        return RecordExtractResponseResultDto(
            job_id=reconciled_job.id,
            slice_id=slc.id,
            correlation_id=reconciled_job.correlation_id,
            requested_by_system=reconciled_job.requested_by_system,
            action=ExtractResponseAction.NOOP.value,
            job_status=reconciled_job.status.value,
            slice_status=ExtractionSliceStatus.FAILED.value,
            trace_id=effective_trace,
            workflow_link_id=bound_link_id,
        )

    upd_recv = await extraction_job_repo.update_slice_status(
        slice_id=slc.id,
        status=ExtractionSliceStatus.RECEIVED,
        batch_manifest_id=resp.batch_id or None,
        updated_at_utc=now_utc,
    )
    if upd_recv.is_err and not isinstance(upd_recv.unwrap_err(), ConflictError):
        raise_temporal_for_domain_error(upd_recv.unwrap_err())

    if job.delivery_mode is DeliveryMode.STREAMING:
        return RecordExtractResponseResultDto(
            job_id=job.id,
            slice_id=slc.id,
            correlation_id=job.correlation_id,
            requested_by_system=job.requested_by_system,
            action=ExtractResponseAction.DELIVER_SINGLE.value,
            job_status=job.status.value,
            slice_status=ExtractionSliceStatus.RECEIVED.value,
            trace_id=effective_trace,
            workflow_link_id=bound_link_id,
        )

    return await _settle_consolidated_response(
        job_id=job.id,
        current_slice_id=slc.id,
        current_slice_status=ExtractionSliceStatus.RECEIVED.value,
        resp=resp,
        partial_sla_policy=partial_sla_policy,
        effective_trace=effective_trace,
        bound_link_id=bound_link_id,
        extraction_job_repo=extraction_job_repo,
        batch_manifest_repo=batch_manifest_repo,
        now_utc=now_utc,
    )


async def reconcile_extraction_job(
    req: ReconcileExtractJobRequestDto,
    *,
    extraction_job_repo: ExtractionJobRepositoryPort,
    clock: Callable[[], datetime],
) -> str:
    """Mark failed/timed-out slices FAILED and atomically reconcile parent ExtractionJob."""
    now_utc = clock()
    for idx, failed_id in enumerate(req.failed_slice_ids):
        if idx % 25 == 0:
            safe_heartbeat(f"reconcile_failed:{idx}/{len(req.failed_slice_ids)}")
        upd = await extraction_job_repo.update_slice_status(
            slice_id=failed_id,
            status=ExtractionSliceStatus.FAILED,
            error_code=req.failure_error_code,
            error_detail=req.failure_error_detail,
            updated_at_utc=now_utc,
        )
        if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
            raise_temporal_for_domain_error(upd.unwrap_err())
    for idx, timed_out_id in enumerate(req.timed_out_slice_ids):
        if idx % 25 == 0:
            safe_heartbeat(f"reconcile_timed_out:{idx}/{len(req.timed_out_slice_ids)}")
        upd = await extraction_job_repo.update_slice_status(
            slice_id=timed_out_id,
            status=ExtractionSliceStatus.FAILED,
            error_code=ExtractErrorCode.SLA_TIMEOUT.value,
            error_detail="HES did not deliver Silver batch before job SLA timeout.",
            updated_at_utc=now_utc,
        )
        if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
            raise_temporal_for_domain_error(upd.unwrap_err())

    reconcile_res = await extraction_job_repo.reconcile_job_from_slices(
        job_id=req.job_id,
        updated_at_utc=now_utc,
    )
    if reconcile_res.is_err:
        raise_temporal_for_domain_error(reconcile_res.unwrap_err())
    job, _ = reconcile_res.unwrap()
    return job.status.value


async def handle_expired_extract_links(
    *,
    extraction_job_repo: ExtractionJobRepositoryPort,
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    mdm_registry: MdmEgressRegistry,
    object_storage: ObjectStoragePort,
    max_decoded_table_bytes: int,
    expired_links: Sequence[WorkflowLink],
    now_utc: datetime,
    clock: Callable[[], datetime],
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
) -> int:
    """Mark overdue slices SLA_TIMEOUT, settle CONSOLIDATED partial-SLA policy, and close jobs."""
    if not expired_links:
        return 0

    handled = 0
    jobs_to_settle: dict[str, str] = {}

    for link in expired_links:
        slice_id = link.correlation_key.strip()
        if not slice_id:
            continue
        job_id, policy = decode_extract_link_secondary_key(link.secondary_key)
        upd = await extraction_job_repo.update_slice_status(
            slice_id=slice_id,
            status=ExtractionSliceStatus.FAILED,
            error_code=ExtractErrorCode.SLA_TIMEOUT.value,
            error_detail="HES did not deliver Silver batch before job SLA timeout.",
            updated_at_utc=now_utc,
        )
        if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
            logger.error(
                "bulk_ami_extract_expiry_slice_update_failed",
                slice_id=slice_id,
                job_id=job_id,
                error_code=upd.unwrap_err().code,
            )
            continue
        handled += 1
        if job_id:
            jobs_to_settle.setdefault(job_id, policy or PartialSlaPolicy.DELIVER_PARTIAL.value)

    for job_id, policy in jobs_to_settle.items():
        loaded = await extraction_job_repo.get_job_with_slices(job_id)
        if loaded is None:
            continue
        job, slices = loaded
        received_slices = [s for s in slices if s.status is ExtractionSliceStatus.RECEIVED]
        still_open = any(s.status in _OPEN_SLICE_STATUSES for s in slices)
        if job.delivery_mode is DeliveryMode.CONSOLIDATED and not still_open and received_slices:
            if policy == PartialSlaPolicy.FAIL_ON_PARTIAL.value:
                await _fail_received_slices_for_partial_policy(
                    received_slices=received_slices,
                    extraction_job_repo=extraction_job_repo,
                    now_utc=now_utc,
                    raise_on_error=False,
                )
            elif batch_manifest_repo is not None:
                ready_batches = await _load_ready_slice_batches(
                    received_slices=received_slices,
                    batch_manifest_repo=batch_manifest_repo,
                )
                if ready_batches:
                    results = await deliver_consolidated_batches(
                        ConsolidatedDeliverRequestDto(
                            correlation_id=job.correlation_id,
                            requested_by_system=job.requested_by_system,
                            job_id=job.id,
                            batches=ready_batches,
                            trace_id=job.trace_id,
                        ),
                        mdm_registry=mdm_registry,
                        object_storage=object_storage,
                        extraction_job_repo=extraction_job_repo,
                        max_decoded_table_bytes=max_decoded_table_bytes,
                        clock=clock,
                        trace_record_link_repo=trace_record_link_repo,
                    )
                    delivered_ids = {r.slice_id for r in results if r.delivered}
                    for slc in received_slices:
                        if slc.id not in delivered_ids:
                            upd_fail = await extraction_job_repo.update_slice_status(
                                slice_id=slc.id,
                                status=ExtractionSliceStatus.FAILED,
                                error_code=ExtractErrorCode.MDM_DELIVERY_FAILED.value,
                                error_detail="Consolidated partial delivery to MDM failed.",
                                updated_at_utc=now_utc,
                            )
                            if upd_fail.is_err and not isinstance(
                                upd_fail.unwrap_err(), ConflictError
                            ):
                                logger.error(
                                    "bulk_ami_extract_expiry_delivery_fail_update_error",
                                    slice_id=slc.id,
                                    job_id=job.id,
                                    error_code=upd_fail.unwrap_err().code,
                                )

        reconcile_res = await extraction_job_repo.reconcile_job_from_slices(
            job_id=job_id,
            updated_at_utc=now_utc,
        )
        if reconcile_res.is_err:
            logger.error(
                "bulk_ami_extract_expiry_reconcile_failed",
                job_id=job_id,
                error_code=reconcile_res.unwrap_err().code,
            )

    return handled


async def resolve_inbound_batch_correlation(
    *,
    extraction_job_repo: ExtractionJobRepositoryPort,
    hes_vendor: str,
    hes_endpoint_key: str,
    window_start_utc: datetime,
    window_end_utc: datetime,
    explicit_correlation_id: str | None = None,
) -> BatchCorrelationResolution:
    """Resolve an inbound async HES Bronze drop without silent misrouting on ambiguous windows."""
    normalized_vendor = hes_vendor.strip().lower()
    normalized_endpoint = hes_endpoint_key.strip()
    if not normalized_vendor:
        raise ValueError("hes_vendor must be non-empty")
    if not normalized_endpoint:
        raise ValueError("hes_endpoint_key must be non-empty")

    for name, ts in (("window_start_utc", window_start_utc), ("window_end_utc", window_end_utc)):
        if ts.tzinfo is None or ts.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware UTC")
    start_norm = window_start_utc.astimezone(UTC)
    end_norm = window_end_utc.astimezone(UTC)
    if end_norm < start_norm:
        raise ValueError("window_end_utc must be >= window_start_utc")

    if explicit_correlation_id is not None and explicit_correlation_id.strip():
        clean_corr = explicit_correlation_id.strip()
        job = await extraction_job_repo.get_job_by_correlation_id(clean_corr)
        if job is None or job.status is not ExtractionJobStatus.RUNNING:
            return BatchCorrelationResolution(
                tier=CorrelationTier.ORPHANED_CORRELATION,
                job_id=job.id if job is not None else None,
                trace_id=job.trace_id if job is not None else None,
            )
        job_slices = await extraction_job_repo.list_slices_by_job_id(job.id)
        matching_slices = [
            slc
            for slc in job_slices
            if slc.hes_vendor.strip().lower() == normalized_vendor
            and slc.hes_endpoint_key.strip() == normalized_endpoint
            and slc.status in _OPEN_SLICE_STATUSES
            and slice_overlaps_window(slc, start_norm=start_norm, end_norm=end_norm)
        ]
        matching_slices = disambiguate_exact_boundary(
            matching_slices, start_norm=start_norm, end_norm=end_norm
        )
        if not matching_slices:
            return BatchCorrelationResolution(
                tier=CorrelationTier.ORPHANED_CORRELATION,
                job_id=job.id,
                trace_id=job.trace_id,
            )
        if len(matching_slices) > 1:
            return BatchCorrelationResolution(
                tier=CorrelationTier.AMBIGUOUS_SLICE_MATCH,
                job_id=job.id,
                trace_id=job.trace_id,
                candidate_slice_ids=tuple(slc.id for slc in matching_slices),
            )
        return BatchCorrelationResolution(
            tier=CorrelationTier.EXPLICIT_CORRELATION_ID,
            slice_id=matching_slices[0].id,
            job_id=job.id,
            trace_id=job.trace_id,
        )

    window_slices = await extraction_job_repo.find_open_slices_for_window(
        hes_vendor=normalized_vendor,
        hes_endpoint_key=normalized_endpoint,
        window_start_utc=start_norm,
        window_end_utc=end_norm,
    )
    active_matches: list[tuple[ExtractionSlice, ExtractionJob]] = []
    job_cache: dict[str, ExtractionJob | None] = {}
    for slc in window_slices:
        if not slice_overlaps_window(slc, start_norm=start_norm, end_norm=end_norm):
            continue
        if slc.job_id not in job_cache:
            job_cache[slc.job_id] = await extraction_job_repo.get_job_by_id(slc.job_id)
        parent = job_cache[slc.job_id]
        if parent is not None and parent.status is ExtractionJobStatus.RUNNING:
            active_matches.append((slc, parent))

    if not active_matches:
        return BatchCorrelationResolution(tier=CorrelationTier.UNSOLICITED_SCHEDULED_DROP)

    if len(active_matches) > 1:
        exact = [
            pair
            for pair in active_matches
            if pair[0].slice_start_utc.astimezone(UTC) == start_norm
            and pair[0].slice_end_utc.astimezone(UTC) == end_norm
        ]
        if len(exact) == 1:
            active_matches = exact
        else:
            return BatchCorrelationResolution(
                tier=CorrelationTier.AMBIGUOUS_SLICE_MATCH,
                candidate_slice_ids=tuple(slc.id for slc, _ in active_matches),
            )

    chosen_slice, parent_job = active_matches[0]
    return BatchCorrelationResolution(
        tier=CorrelationTier.OPEN_SLICE_WINDOW_MATCH,
        slice_id=chosen_slice.id,
        job_id=chosen_slice.job_id,
        trace_id=parent_job.trace_id,
    )


__all__ = [
    "deliver_consolidated_batches",
    "deliver_silver_slice",
    "handle_expired_extract_links",
    "reconcile_extraction_job",
    "record_hes_extract_response",
    "resolve_inbound_batch_correlation",
]
