"""Thin Temporal activity facade for MDM Multi-HES Historical Interval Extraction."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

import structlog
from temporalio import activity

from connectors.runtime.outbound import (
    HesConnectorRegistry,
    HesSliceDispatchSpec,
    MdmEgressRegistry,
)
from energy.domain.models import (
    EnergyEntity,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionSliceStatus,
    MeterHesBindingRepositoryPort,
)
from energy.domain.vee.schemas import MAX_UNCOMPRESSED_TABLE_BYTES
from energy.use_cases.bulk_ami_extract.activities.manifest_store import (
    load_slice_plan_shard,
    parse_aware_iso_utc,
    parse_serial_list_bytes,
)
from energy.use_cases.bulk_ami_extract.activities.silver_delivery import (
    deliver_consolidated_batches,
    deliver_silver_slice,
)
from energy.use_cases.bulk_ami_extract.activities.slice_planner import plan_hes_slices
from energy.use_cases.bulk_ami_extract.contracts import (
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    FinalizeExtractJobRequestDto,
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
    resolve_extraction_job_status,
)
from seedwork import ConflictError, utc_now
from storage import ObjectStoragePort
from strace import TraceRecordLink, TraceRecordLinkRepositoryPort
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


class MdmExtractActivities:
    """Hexagonal activity adapter set for Flow 1 (Claim-Check-safe, retry-idempotent)."""

    def __init__(
        self,
        *,
        hes_binding_repo: MeterHesBindingRepositoryPort,
        extraction_job_repo: ExtractionJobRepositoryPort,
        hes_registry: HesConnectorRegistry,
        object_storage: ObjectStoragePort,
        mdm_registry: MdmEgressRegistry,
        allowed_mdm_systems: Sequence[str] | None = None,
        max_decoded_table_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if max_decoded_table_bytes <= 0:
            raise ValueError("max_decoded_table_bytes must be positive.")
        self._hes_binding_repo = hes_binding_repo
        self._extraction_job_repo = extraction_job_repo
        self._hes_registry = hes_registry
        self._object_storage = object_storage
        self._mdm_registry = mdm_registry
        self._trace_record_link_repo = trace_record_link_repo
        self._max_decoded_table_bytes = max_decoded_table_bytes
        self._allowed_mdm_systems: frozenset[str] | None = None
        if allowed_mdm_systems is not None:
            if isinstance(allowed_mdm_systems, str):
                raise TypeError(
                    "allowed_mdm_systems must be a sequence of MDM system names, not a bare str."
                )
            normalized = frozenset(s.strip().lower() for s in allowed_mdm_systems if s.strip())
            if not normalized:
                raise ValueError("allowed_mdm_systems must contain at least one non-blank name.")
            self._allowed_mdm_systems = normalized
        self._clock: Callable[[], datetime] = clock or utc_now

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.resolve_and_plan_hes_slices")
    async def resolve_and_plan_hes_slices(
        self, cmd: MdmExtractWorkflowInput
    ) -> MultiHesSlicePlanDto:
        return await plan_hes_slices(
            cmd,
            hes_binding_repo=self._hes_binding_repo,
            extraction_job_repo=self._extraction_job_repo,
            object_storage=self._object_storage,
            mdm_registry=self._mdm_registry,
            allowed_mdm_systems=self._allowed_mdm_systems,
            clock=self._clock,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.load_hes_extract_slice_shard")
    async def load_hes_extract_slice_shard(
        self, req: LoadSliceShardRequestDto
    ) -> list[PlannedSliceDto]:
        """Load one bounded PlannedSliceDto shard from an S3 Claim-Check slice plan manifest."""
        return await load_slice_plan_shard(
            object_storage=self._object_storage,
            manifest_uri=req.manifest_uri,
            hes_vendor=req.hes_vendor,
            start_index=req.start_index,
            slice_count=req.slice_count,
        )

    @activity_tier(ActivityQueueTarget.EGRESS)
    @activity.defn(name="energy.dispatch_hes_extract_slice")
    async def dispatch_hes_extract_slice(
        self, req: DispatchSliceRequestDto
    ) -> DispatchSliceResultDto:
        """Load Claim-Check meter serials from storage, dispatch to HES, and mark DISPATCHED."""
        connector_res = self._hes_registry.resolve(req.slice.hes_vendor)
        if connector_res.is_err:
            raise_temporal_for_domain_error(connector_res.unwrap_err())

        manifest_res = await self._object_storage.get_bytes(req.slice.meter_serials_uri)
        if manifest_res.is_err:
            raise_temporal_for_domain_error(manifest_res.unwrap_err())
        meter_serials = tuple(parse_serial_list_bytes(manifest_res.unwrap()))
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
            range_start_utc=parse_aware_iso_utc(
                req.slice.slice_start_iso, field_name="slice_start_iso"
            ),
            range_end_utc=parse_aware_iso_utc(req.slice.slice_end_iso, field_name="slice_end_iso"),
            callback_url=req.callback_url,
            idempotency_key=f"hes:extract:{req.correlation_id}:{req.slice.slice_id}",
            entity_type=EnergyEntity.EXTRACTION_SLICE.value,
            contains_pii=False,
        )
        if activity.in_activity():
            activity.heartbeat(f"dispatch_hes:{req.slice.slice_id}")

        dispatch_res = await connector_res.unwrap().dispatch_interval_extract(spec)
        if dispatch_res.is_err:
            raise_temporal_for_domain_error(dispatch_res.unwrap_err())
        ack = dispatch_res.unwrap()

        update_res = await self._extraction_job_repo.update_slice_status(
            slice_id=req.slice.slice_id,
            status=ExtractionSliceStatus.DISPATCHED,
            updated_at_utc=self._clock(),
        )
        if update_res.is_err:
            err = update_res.unwrap_err()
            if not isinstance(err, ConflictError):
                raise_temporal_for_domain_error(err)

        if self._trace_record_link_repo is not None and req.correlation_id.strip():
            link_res = await self._trace_record_link_repo.bulk_upsert(
                (
                    TraceRecordLink.create(
                        trace_id=req.correlation_id,
                        entity_key=EnergyEntity.INTERVAL_READINGS.explorer_key,
                        record_id=req.slice.slice_id,
                        display_key=f"{req.slice.hes_vendor}:{req.slice.hes_endpoint_key}",
                        secondary_key=req.slice.job_id,
                        summary=f"{req.slice.meter_count} meters dispatched",
                        status=ExtractionSliceStatus.DISPATCHED.value,
                        created_at_utc=self._clock(),
                    ),
                )
            )
            if link_res.is_err:
                logger.error(
                    "bulk_ami_trace_record_links_upsert_failed",
                    trace_id=req.correlation_id,
                    slice_id=req.slice.slice_id,
                    error_code=link_res.unwrap_err().code,
                )

        return DispatchSliceResultDto(
            slice_id=req.slice.slice_id,
            hes_vendor=req.slice.hes_vendor,
            external_request_id=ack.external_request_id,
            delivery_ledger_id=ack.delivery_ledger_id or "",
        )

    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name="energy.deliver_silver_slice_to_mdm")
    async def deliver_silver_slice_to_mdm(
        self, req: SliceDeliverRequestDto
    ) -> SliceDeliverResultDto:
        result = await deliver_silver_slice(
            req,
            mdm_registry=self._mdm_registry,
            object_storage=self._object_storage,
            extraction_job_repo=self._extraction_job_repo,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
            clock=self._clock,
        )
        if self._trace_record_link_repo is not None and req.correlation_id.strip():
            link_res = await self._trace_record_link_repo.bulk_upsert(
                (
                    TraceRecordLink.create(
                        trace_id=req.correlation_id,
                        entity_key=EnergyEntity.INTERVAL_READINGS.explorer_key,
                        record_id=req.batch_id,
                        display_key=req.slice_id,
                        secondary_key=req.hes_vendor,
                        summary=f"{req.record_count} readings delivered to {req.requested_by_system}",
                        status=ExtractionSliceStatus.DELIVERED.value,
                        delivery_status=ExtractionSliceStatus.DELIVERED.value,
                        created_at_utc=self._clock(),
                    ),
                )
            )
            if link_res.is_err:
                logger.error(
                    "bulk_ami_trace_record_links_upsert_failed",
                    trace_id=req.correlation_id,
                    slice_id=req.slice_id,
                    batch_id=req.batch_id,
                    error_code=link_res.unwrap_err().code,
                )
        return result

    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name="energy.deliver_consolidated_batches_to_mdm")
    async def deliver_consolidated_batches_to_mdm(
        self, req: ConsolidatedDeliverRequestDto
    ) -> list[SliceDeliverResultDto]:
        return await deliver_consolidated_batches(
            req,
            mdm_registry=self._mdm_registry,
            object_storage=self._object_storage,
            extraction_job_repo=self._extraction_job_repo,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
            clock=self._clock,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.finalize_extraction_job")
    async def finalize_extraction_job(self, req: FinalizeExtractJobRequestDto) -> str:
        """Mark failed/timed-out slices FAILED in PG (preventing Tier 2 poisoning) and close job."""
        now_utc = self._clock()
        for idx, failed_id in enumerate(req.failed_slice_ids):
            if activity.in_activity() and idx % 25 == 0:
                activity.heartbeat(f"finalize_failed:{idx}/{len(req.failed_slice_ids)}")
            upd = await self._extraction_job_repo.update_slice_status(
                slice_id=failed_id,
                status=ExtractionSliceStatus.FAILED,
                error_code="SLICE_FAILED",
                error_detail="Marked failed during extraction job finalization.",
                updated_at_utc=now_utc,
            )
            if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
                raise_temporal_for_domain_error(upd.unwrap_err())
        for idx, timed_out_id in enumerate(req.timed_out_slice_ids):
            if activity.in_activity() and idx % 25 == 0:
                activity.heartbeat(f"finalize_timed_out:{idx}/{len(req.timed_out_slice_ids)}")
            upd = await self._extraction_job_repo.update_slice_status(
                slice_id=timed_out_id,
                status=ExtractionSliceStatus.FAILED,
                error_code="SLA_TIMEOUT",
                error_detail="HES did not deliver Silver batch before job SLA timeout.",
                updated_at_utc=now_utc,
            )
            if upd.is_err and not isinstance(upd.unwrap_err(), ConflictError):
                raise_temporal_for_domain_error(upd.unwrap_err())

        existing = await self._extraction_job_repo.get_job_by_id(req.job_id)
        if existing is None:
            existing = await self._extraction_job_repo.get_job_by_correlation_id(req.correlation_id)
        if existing is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"ExtractionJob '{req.job_id}' does not exist.",
            )

        final_status = resolve_extraction_job_status(
            total_slices=req.total_slices,
            completed_slices=req.completed_slices,
            failed_slices=req.failed_slices,
            timed_out_slices=req.timed_out_slices,
        )

        updated = ExtractionJob(
            id=existing.id,
            correlation_id=existing.correlation_id,
            temporal_workflow_id=existing.temporal_workflow_id,
            requested_by_system=existing.requested_by_system,
            range_start_utc=existing.range_start_utc,
            range_end_utc=existing.range_end_utc,
            delivery_mode=existing.delivery_mode,
            total_slices=req.total_slices,
            completed_slices=req.completed_slices,
            failed_slices=req.failed_slices + req.timed_out_slices,
            status=final_status,
            created_at_utc=existing.created_at_utc,
            completed_at_utc=now_utc,
        )
        save_res = await self._extraction_job_repo.save_job(updated)
        if save_res.is_err:
            raise_temporal_for_domain_error(save_res.unwrap_err())
        return final_status.value
