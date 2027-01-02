"""Thin Temporal @activity.defn facade wiring DI & tiers to Bulk AMI dispatch/response modules."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

from temporalio import activity

from connectors.runtime.outbound import HesConnectorRegistry, MdmEgressRegistry
from correlation import WorkflowLinkRepositoryPort, complete_step2_link
from energy.domain.models import (
    BatchManifestRepositoryPort,
    ExtractionJobRepositoryPort,
    MeterHesBindingRepositoryPort,
)
from energy.domain.vee.schemas import MAX_UNCOMPRESSED_TABLE_BYTES
from energy.use_cases.bulk_ami_extract.dispatch import (
    dispatch_hes_extract_slice,
    load_hes_extract_slice_shard,
    plan_hes_extract_slices,
)
from energy.use_cases.bulk_ami_extract.response import (
    deliver_consolidated_batches,
    deliver_silver_slice,
    reconcile_extraction_job,
    record_hes_extract_response,
)
from energy.use_cases.bulk_ami_extract.workflow import (
    ACTIVITY_COMPLETE_LINK,
    ACTIVITY_DELIVER_CONSOLIDATED,
    ACTIVITY_DELIVER_SLICE,
    ACTIVITY_DISPATCH_SLICE,
    ACTIVITY_LOAD_SLICE_SHARD,
    ACTIVITY_PLAN_SLICES,
    ACTIVITY_RECONCILE_JOB,
    ACTIVITY_RECORD_RESPONSE,
    CompleteExtractLinkRequestDto,
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    LoadSliceShardRequestDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PlannedSliceDto,
    ReconcileExtractJobRequestDto,
    RecordExtractResponseRequestDto,
    RecordExtractResponseResultDto,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
)
from seedwork import utc_now
from storage import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort
from temporal import ActivityQueueTarget, activity_tier
from temporal.errors import raise_temporal_for_domain_error


class MdmExtractActivities:
    """Thin Temporal activity adapter delegating Step 1 to dispatch.py and Step 2 to response.py."""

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
        workflow_link_repo: WorkflowLinkRepositoryPort | None = None,
        batch_manifest_repo: BatchManifestRepositoryPort | None = None,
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
        self._workflow_link_repo = workflow_link_repo
        self._batch_manifest_repo = batch_manifest_repo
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
    @activity.defn(name=ACTIVITY_PLAN_SLICES)
    async def resolve_and_plan_hes_slices(
        self, cmd: MdmExtractWorkflowInput
    ) -> MultiHesSlicePlanDto:
        return await plan_hes_extract_slices(
            cmd,
            hes_binding_repo=self._hes_binding_repo,
            extraction_job_repo=self._extraction_job_repo,
            object_storage=self._object_storage,
            mdm_registry=self._mdm_registry,
            allowed_mdm_systems=self._allowed_mdm_systems,
            workflow_link_repo=self._workflow_link_repo,
            clock=self._clock,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_LOAD_SLICE_SHARD)
    async def load_hes_extract_slice_shard(
        self, req: LoadSliceShardRequestDto
    ) -> list[PlannedSliceDto]:
        return await load_hes_extract_slice_shard(req, object_storage=self._object_storage)

    @activity_tier(ActivityQueueTarget.EGRESS)
    @activity.defn(name=ACTIVITY_DISPATCH_SLICE)
    async def dispatch_hes_extract_slice(
        self, req: DispatchSliceRequestDto
    ) -> DispatchSliceResultDto:
        return await dispatch_hes_extract_slice(
            req,
            hes_registry=self._hes_registry,
            object_storage=self._object_storage,
            extraction_job_repo=self._extraction_job_repo,
            trace_record_link_repo=self._trace_record_link_repo,
            clock=self._clock,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_RECORD_RESPONSE)
    async def record_hes_extract_response(
        self, req: RecordExtractResponseRequestDto
    ) -> RecordExtractResponseResultDto:
        return await record_hes_extract_response(
            req,
            extraction_job_repo=self._extraction_job_repo,
            workflow_link_repo=self._workflow_link_repo,
            batch_manifest_repo=self._batch_manifest_repo,
            clock=self._clock,
        )

    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name=ACTIVITY_DELIVER_SLICE)
    async def deliver_silver_slice_to_mdm(
        self, req: SliceDeliverRequestDto
    ) -> SliceDeliverResultDto:
        return await deliver_silver_slice(
            req,
            mdm_registry=self._mdm_registry,
            object_storage=self._object_storage,
            extraction_job_repo=self._extraction_job_repo,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
            clock=self._clock,
            trace_record_link_repo=self._trace_record_link_repo,
        )

    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name=ACTIVITY_DELIVER_CONSOLIDATED)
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
            trace_record_link_repo=self._trace_record_link_repo,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_RECONCILE_JOB)
    async def reconcile_extraction_job(self, req: ReconcileExtractJobRequestDto) -> str:
        return await reconcile_extraction_job(
            req,
            extraction_job_repo=self._extraction_job_repo,
            clock=self._clock,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_COMPLETE_LINK)
    async def complete_extract_workflow_link(self, req: CompleteExtractLinkRequestDto) -> int:
        res = await complete_step2_link(
            self._workflow_link_repo,
            child_workflow_id=req.child_workflow_id,
            succeeded=req.succeeded,
            completed_at_utc=self._clock(),
        )
        if res.is_err:
            raise_temporal_for_domain_error(res.unwrap_err())
        return res.unwrap()


__all__ = ["MdmExtractActivities"]
