"""Parent scatter-gather Temporal workflow for MDM Multi-HES Historical Interval Extraction."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError

from energy.domain.models import DeliveryMode
from energy.use_cases.bulk_ami_extract.child_workflow import HesVendorExtractChildWorkflow
from energy.use_cases.bulk_ami_extract.contracts import (
    ConsolidatedDeliverRequestDto,
    ExtractJobProgressDto,
    ExtractJobSummaryDto,
    FinalizeExtractJobRequestDto,
    HesVendorExtractInput,
    HesVendorExtractResultDto,
    HesVendorProgressDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PartialSlaPolicy,
    SliceBatchReadySignal,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
    VendorShardRangeDto,
    resolve_extraction_job_status,
)
from temporal.contracts import (
    WorkflowTaskQueue,
    validate_temporal_payload_size,
)
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_ACTIVITY_PLAN_SLICES = "energy.resolve_and_plan_hes_slices"
_ACTIVITY_DELIVER_SLICE = "energy.deliver_silver_slice_to_mdm"
_ACTIVITY_DELIVER_CONSOLIDATED = "energy.deliver_consolidated_batches_to_mdm"
_ACTIVITY_FINALIZE_JOB = "energy.finalize_extraction_job"

_MAX_CONCURRENT_CHILD_WORKFLOWS = 12


async def _deliver_consolidated_ready_batches(
    *,
    correlation_id: str,
    requested_by_system: str,
    job_id: str,
    all_ready: list[SliceBatchReadySignal],
) -> set[str]:
    delivered_ids: set[str] = set()
    chunk_size = 500
    for start in range(0, len(all_ready), chunk_size):
        batch_chunk = all_ready[start : start + chunk_size]
        req_dto = ConsolidatedDeliverRequestDto(
            correlation_id=correlation_id,
            requested_by_system=requested_by_system,
            job_id=job_id,
            batches=batch_chunk,
        )
        size_check = validate_temporal_payload_size(req_dto)
        if size_check.is_err:
            for single in batch_chunk:
                try:
                    s_res: SliceDeliverResultDto = await workflow.execute_activity(
                        _ACTIVITY_DELIVER_SLICE,
                        SliceDeliverRequestDto(
                            correlation_id=correlation_id,
                            requested_by_system=requested_by_system,
                            slice_id=single.slice_id,
                            batch_id=single.batch_id,
                            silver_uri=single.silver_uri,
                            record_count=single.record_count,
                            payload_sha256=single.payload_sha256,
                            hes_vendor=single.hes_vendor,
                        ),
                        task_queue=WorkflowTaskQueue.BATCH.value,
                        start_to_close_timeout=timedelta(minutes=5),
                        heartbeat_timeout=timedelta(seconds=30),
                        retry_policy=build_activity_retry_policy(maximum_attempts=5),
                        result_type=SliceDeliverResultDto,
                    )
                    if s_res.delivered:
                        delivered_ids.add(s_res.slice_id)
                except ActivityError:
                    continue
            continue

        try:
            delivered_results: list[SliceDeliverResultDto] = await workflow.execute_activity(
                _ACTIVITY_DELIVER_CONSOLIDATED,
                req_dto,
                task_queue=WorkflowTaskQueue.BATCH.value,
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=timedelta(seconds=60),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=list[SliceDeliverResultDto],
            )
            for res in delivered_results:
                if res.delivered:
                    delivered_ids.add(res.slice_id)
        except ActivityError:
            continue
    return delivered_ids


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(_ACTIVITY_PLAN_SLICES, _ACTIVITY_FINALIZE_JOB),
)
@workflow.defn(name="energy.MdmHesExtractWorkflow")
class MdmHesExtractWorkflow:
    """Parent scatter-gather orchestrator spawning bounded sharded HesVendorExtractChildWorkflow waves."""

    def __init__(self) -> None:
        self._correlation_id = ""
        self._shard_progress: dict[tuple[str, int], HesVendorProgressDto] = {}

    @workflow.signal(name="hes_progress_updated")
    def hes_progress_updated(self, update: HesVendorProgressDto) -> None:
        self._shard_progress[(update.hes_vendor, update.shard_start_index)] = update

    @workflow.query(name="progress")
    def progress(self) -> ExtractJobProgressDto:
        vendors: dict[str, HesVendorProgressDto] = {}
        for item in self._shard_progress.values():
            prev = vendors.get(item.hes_vendor)
            if prev is None:
                vendors[item.hes_vendor] = HesVendorProgressDto(
                    hes_vendor=item.hes_vendor,
                    total_slices=item.total_slices,
                    dispatched_slices=item.dispatched_slices,
                    completed_slices=item.completed_slices,
                    failed_slices=item.failed_slices,
                    timed_out_slices=item.timed_out_slices,
                )
            else:
                vendors[item.hes_vendor] = HesVendorProgressDto(
                    hes_vendor=item.hes_vendor,
                    total_slices=prev.total_slices + item.total_slices,
                    dispatched_slices=prev.dispatched_slices + item.dispatched_slices,
                    completed_slices=prev.completed_slices + item.completed_slices,
                    failed_slices=prev.failed_slices + item.failed_slices,
                    timed_out_slices=prev.timed_out_slices + item.timed_out_slices,
                )
        return ExtractJobProgressDto(
            correlation_id=self._correlation_id,
            total_slices=sum(v.total_slices for v in vendors.values()),
            dispatched_slices=sum(v.dispatched_slices for v in vendors.values()),
            completed_slices=sum(v.completed_slices for v in vendors.values()),
            failed_slices=sum(v.failed_slices for v in vendors.values()),
            timed_out_slices=sum(v.timed_out_slices for v in vendors.values()),
            vendors=vendors,
        )

    async def _run_child_spec(
        self,
        *,
        sem: asyncio.Semaphore,
        parent_wf_id: str,
        job_id: str,
        correlation_id: str,
        requested_by_system: str,
        shard: VendorShardRangeDto,
        slice_manifest_uri: str,
        child_id: str,
        cmd: MdmExtractWorkflowInput,
    ) -> HesVendorExtractResultDto:
        async with sem:
            return await workflow.execute_child_workflow(
                HesVendorExtractChildWorkflow.run,
                HesVendorExtractInput(
                    parent_workflow_id=parent_wf_id,
                    job_id=job_id,
                    correlation_id=correlation_id,
                    requested_by_system=requested_by_system,
                    hes_vendor=shard.hes_vendor,
                    slice_manifest_uri=slice_manifest_uri,
                    shard_start_index=shard.start_index,
                    shard_slice_count=shard.slice_count,
                    delivery_mode=cmd.delivery_mode,
                    sla_timeout_seconds=cmd.sla_timeout_seconds,
                    callback_url=cmd.callback_url,
                ),
                id=child_id,
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

    @workflow.run
    async def run(self, cmd: MdmExtractWorkflowInput) -> ExtractJobSummaryDto:
        correlation_id = cmd.correlation_id.strip()
        requested_by_system = cmd.requested_by_system.strip().lower()
        self._correlation_id = correlation_id

        plan: MultiHesSlicePlanDto = await workflow.execute_activity(
            _ACTIVITY_PLAN_SLICES,
            cmd,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_activity_retry_policy(maximum_attempts=3),
            result_type=MultiHesSlicePlanDto,
        )

        parent_wf_id = workflow.info().workflow_id
        child_specs: list[tuple[VendorShardRangeDto, str]] = []
        if plan.slice_manifest_uri and plan.vendor_shards:
            shards_per_vendor: dict[str, int] = {}
            for shard in plan.vendor_shards:
                shards_per_vendor[shard.hes_vendor] = shards_per_vendor.get(shard.hes_vendor, 0) + 1
            seen_vendor_idx: dict[str, int] = {}
            for shard in plan.vendor_shards:
                idx = seen_vendor_idx.get(shard.hes_vendor, 0)
                seen_vendor_idx[shard.hes_vendor] = idx + 1
                self._shard_progress[(shard.hes_vendor, shard.start_index)] = HesVendorProgressDto(
                    hes_vendor=shard.hes_vendor,
                    total_slices=shard.slice_count,
                    dispatched_slices=0,
                    completed_slices=0,
                    failed_slices=0,
                    timed_out_slices=0,
                    shard_start_index=shard.start_index,
                )
                child_id = (
                    f"{correlation_id}:hes:{shard.hes_vendor}"
                    if shards_per_vendor[shard.hes_vendor] == 1
                    else f"{correlation_id}:hes:{shard.hes_vendor}:shard:{idx}"
                )
                child_specs.append((shard, child_id))

        sem = asyncio.Semaphore(_MAX_CONCURRENT_CHILD_WORKFLOWS)
        manifest_uri = plan.slice_manifest_uri or ""
        raw_results = (
            await asyncio.gather(
                *(
                    self._run_child_spec(
                        sem=sem,
                        parent_wf_id=parent_wf_id,
                        job_id=plan.job_id,
                        correlation_id=correlation_id,
                        requested_by_system=requested_by_system,
                        shard=shard,
                        slice_manifest_uri=manifest_uri,
                        child_id=child_id,
                        cmd=cmd,
                    )
                    for shard, child_id in child_specs
                ),
                return_exceptions=True,
            )
            if child_specs
            else []
        )
        vendor_results: list[HesVendorExtractResultDto] = []
        for (shard, _cid), res in zip(child_specs, raw_results, strict=True):
            if isinstance(res, BaseException):
                if not isinstance(res, Exception):
                    raise res
                vendor_results.append(
                    HesVendorExtractResultDto(
                        hes_vendor=shard.hes_vendor,
                        total_slices=shard.slice_count,
                        completed_slices=0,
                        failed_slices=shard.slice_count,
                        timed_out_slices=0,
                        failed_slice_ids=[],
                    )
                )
            else:
                vendor_results.append(res)

        total_slices = sum(r.total_slices for r in vendor_results)
        completed_slices = sum(r.completed_slices for r in vendor_results)
        failed_slices = sum(r.failed_slices for r in vendor_results)
        timed_out_slices = sum(r.timed_out_slices for r in vendor_results)
        all_failed_ids = [sid for r in vendor_results for sid in r.failed_slice_ids]
        all_timed_out_ids = [sid for r in vendor_results for sid in r.timed_out_slice_ids]

        if cmd.delivery_mode == DeliveryMode.CONSOLIDATED.value:
            all_ready = [batch for r in vendor_results for batch in r.ready_batches]
            has_incomplete = (failed_slices + timed_out_slices) > 0
            if has_incomplete and cmd.partial_sla_policy == PartialSlaPolicy.FAIL_ON_PARTIAL.value:
                all_failed_ids.extend(b.slice_id for b in all_ready)
                failed_slices += len(all_ready)
                completed_slices = 0
            elif all_ready:
                delivered_ids = await _deliver_consolidated_ready_batches(
                    correlation_id=correlation_id,
                    requested_by_system=requested_by_system,
                    job_id=plan.job_id,
                    all_ready=all_ready,
                )
                completed_slices = len(delivered_ids)
                undelivered = [b.slice_id for b in all_ready if b.slice_id not in delivered_ids]
                all_failed_ids.extend(undelivered)
                failed_slices += len(undelivered)

        final_status = resolve_extraction_job_status(
            total_slices=total_slices,
            completed_slices=completed_slices,
            failed_slices=failed_slices,
            timed_out_slices=timed_out_slices,
        ).value

        await workflow.execute_activity(
            _ACTIVITY_FINALIZE_JOB,
            FinalizeExtractJobRequestDto(
                job_id=plan.job_id,
                correlation_id=correlation_id,
                total_slices=total_slices,
                completed_slices=completed_slices,
                failed_slices=failed_slices,
                timed_out_slices=timed_out_slices,
                failed_slice_ids=sorted(set(all_failed_ids)),
                timed_out_slice_ids=sorted(set(all_timed_out_ids)),
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_activity_retry_policy(maximum_attempts=5),
        )

        return ExtractJobSummaryDto(
            job_id=plan.job_id,
            correlation_id=correlation_id,
            status=final_status,
            total_slices=total_slices,
            completed_slices=completed_slices,
            failed_slices=failed_slices,
            timed_out_slices=timed_out_slices,
            unmapped_meter_count=plan.unmapped_meter_count,
            vendor_results=vendor_results,
        )
