"""Isolated per-HES Child Workflow for MDM Multi-HES Historical Interval Extraction."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, TemporalError

from energy.domain.models import DeliveryMode
from energy.use_cases.bulk_ami_extract._child_tracker import HesVendorSliceTracker
from energy.use_cases.bulk_ami_extract.contracts import (
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    HesVendorExtractInput,
    HesVendorExtractResultDto,
    HesVendorProgressDto,
    LoadSliceShardRequestDto,
    PlannedSliceDto,
    SliceBatchReadySignal,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
    SliceFailedSignal,
)
from temporal.contracts import WorkflowTaskQueue, egress_task_queue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_ACTIVITY_LOAD_SLICE_SHARD = "energy.load_hes_extract_slice_shard"
_ACTIVITY_DISPATCH_SLICE = "energy.dispatch_hes_extract_slice"
_ACTIVITY_DELIVER_SLICE = "energy.deliver_silver_slice_to_mdm"

_MAX_CONCURRENT_SLICE_DISPATCHES = 16
_MAX_CONCURRENT_MDM_DELIVERIES = 8
_PROGRESS_REPORT_MIN_INTERVAL_SECONDS = 10.0


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=(_ACTIVITY_LOAD_SLICE_SHARD,))
@workflow.defn(name="energy.HesVendorExtractChildWorkflow")
class HesVendorExtractChildWorkflow:
    """Per-HES Child Workflow with S3 Claim-Check shard load, parallel delivery, and continue_as_new."""

    def __init__(self) -> None:
        self._tracker = HesVendorSliceTracker()
        self._requested_by_system = ""
        self._last_progress_report_at: datetime | None = None

    @workflow.signal(name="slice_batch_ready")
    def slice_batch_ready(self, signal: SliceBatchReadySignal) -> None:
        self._tracker.accept_ready_signal(signal)

    @workflow.signal(name="slice_failed")
    def slice_failed(self, signal: SliceFailedSignal) -> None:
        self._tracker.accept_failed_signal(signal)

    @workflow.query(name="progress")
    def progress(self) -> HesVendorProgressDto:
        return self._tracker.progress()

    async def _report_progress_to_parent(
        self, parent_workflow_id: str, *, force: bool = False
    ) -> None:
        if not parent_workflow_id:
            return
        now = workflow.now()
        if (
            not force
            and self._last_progress_report_at is not None
            and (now - self._last_progress_report_at).total_seconds()
            < _PROGRESS_REPORT_MIN_INTERVAL_SECONDS
        ):
            return
        self._last_progress_report_at = now
        try:
            parent_handle = workflow.get_external_workflow_handle(parent_workflow_id)
            await parent_handle.signal("hes_progress_updated", self._tracker.progress())
        except TemporalError:
            return

    async def _dispatch_one_slice(
        self,
        *,
        sem: asyncio.Semaphore,
        cmd: HesVendorExtractInput,
        hes_queue: str,
        slc: PlannedSliceDto,
    ) -> None:
        async with sem:
            try:
                await workflow.execute_activity(
                    _ACTIVITY_DISPATCH_SLICE,
                    DispatchSliceRequestDto(
                        correlation_id=cmd.correlation_id, slice=slc, callback_url=cmd.callback_url
                    ),
                    task_queue=hes_queue,
                    start_to_close_timeout=timedelta(minutes=2),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                    result_type=DispatchSliceResultDto,
                )
                self._tracker.dispatched_slice_ids.add(slc.slice_id)
            except ActivityError as exc:
                if (
                    slc.slice_id not in self._tracker.ready_batches
                    and slc.slice_id not in self._tracker.delivered_slice_ids
                ):
                    self._tracker.failed_slices[slc.slice_id] = SliceFailedSignal(
                        slice_id=slc.slice_id,
                        error_code="HES_DISPATCH_FAILED",
                        error_detail=str(exc),
                    )

    async def _deliver_one_batch(self, correlation_id: str, signal: SliceBatchReadySignal) -> None:
        try:
            deliver_res: SliceDeliverResultDto = await workflow.execute_activity(
                _ACTIVITY_DELIVER_SLICE,
                SliceDeliverRequestDto(
                    correlation_id=correlation_id,
                    requested_by_system=self._requested_by_system,
                    slice_id=signal.slice_id,
                    batch_id=signal.batch_id,
                    silver_uri=signal.silver_uri,
                    record_count=signal.record_count,
                    payload_sha256=signal.payload_sha256,
                    hes_vendor=signal.hes_vendor,
                ),
                task_queue=WorkflowTaskQueue.BATCH.value,
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=SliceDeliverResultDto,
            )
            if deliver_res.delivered:
                self._tracker.delivered_slice_ids.add(signal.slice_id)
                self._tracker.delivered_batch_ids.append(deliver_res.batch_id)
            else:
                self._tracker.ready_batches.pop(signal.slice_id, None)
                self._tracker.failed_slices[signal.slice_id] = SliceFailedSignal(
                    slice_id=signal.slice_id,
                    error_code="MDM_DELIVERY_REJECTED",
                    error_detail="MDM delivery returned delivered=False",
                )
        except ActivityError as exc:
            self._tracker.ready_batches.pop(signal.slice_id, None)
            self._tracker.failed_slices[signal.slice_id] = SliceFailedSignal(
                slice_id=signal.slice_id,
                error_code="MDM_DELIVERY_FAILED",
                error_detail=str(exc),
            )

    async def _drain_streaming_deliveries(self, correlation_id: str) -> None:
        if not self._tracker.is_streaming or not self._tracker.pending_streaming_deliveries:
            return
        to_deliver = list(self._tracker.pending_streaming_deliveries)
        self._tracker.pending_streaming_deliveries.clear()
        if len(to_deliver) == 1:
            await self._deliver_one_batch(correlation_id, to_deliver[0])
            return
        sem = asyncio.Semaphore(_MAX_CONCURRENT_MDM_DELIVERIES)

        async def _bounded_deliver(sig: SliceBatchReadySignal) -> None:
            async with sem:
                await self._deliver_one_batch(correlation_id, sig)

        await asyncio.gather(*(_bounded_deliver(sig) for sig in to_deliver))

    @workflow.run
    async def run(self, cmd: HesVendorExtractInput) -> HesVendorExtractResultDto:
        hes_vendor = cmd.hes_vendor.strip().lower()
        self._requested_by_system = cmd.requested_by_system.strip().lower()
        is_streaming = cmd.delivery_mode == DeliveryMode.STREAMING.value

        active_slices: list[PlannedSliceDto] = []
        if cmd.shard_slice_count > 0:
            active_slices = await workflow.execute_activity(
                _ACTIVITY_LOAD_SLICE_SHARD,
                LoadSliceShardRequestDto(
                    manifest_uri=cmd.slice_manifest_uri,
                    hes_vendor=hes_vendor,
                    start_index=cmd.shard_start_index,
                    slice_count=cmd.shard_slice_count,
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=list[PlannedSliceDto],
            )

        self._tracker.initialize(
            hes_vendor=hes_vendor,
            is_streaming=is_streaming,
            active_slices=active_slices,
            cmd=cmd,
        )

        hes_queue = egress_task_queue(hes_vendor)
        pending_dispatch = [
            slc for slc in active_slices if slc.slice_id not in self._tracker.dispatched_slice_ids
        ]
        if pending_dispatch:
            sem = asyncio.Semaphore(_MAX_CONCURRENT_SLICE_DISPATCHES)
            await asyncio.gather(
                *(
                    self._dispatch_one_slice(sem=sem, cmd=cmd, hes_queue=hes_queue, slc=slc)
                    for slc in pending_dispatch
                )
            )
        await self._report_progress_to_parent(cmd.parent_workflow_id, force=True)

        now_epoch = workflow.now().timestamp()
        deadline_epoch = (
            cmd.deadline_epoch_seconds
            if cmd.deadline_epoch_seconds is not None
            else now_epoch + max(1, cmd.sla_timeout_seconds)
        )
        deadline_task: asyncio.Task[None] = asyncio.create_task(
            workflow.sleep(max(0.0, deadline_epoch - now_epoch))
        )
        should_continue = False
        try:
            while not self._tracker.all_slices_resolved() and not deadline_task.done():
                wait_task: asyncio.Task[None] = asyncio.create_task(
                    workflow.wait_condition(
                        lambda: (
                            self._tracker.all_slices_resolved()
                            or (
                                self._tracker.is_streaming
                                and bool(self._tracker.pending_streaming_deliveries)
                            )
                            or workflow.info().is_continue_as_new_suggested()
                        )
                    )
                )
                done, _ = await workflow.wait(
                    (wait_task, deadline_task), return_when=asyncio.FIRST_COMPLETED
                )
                if not wait_task.done():
                    wait_task.cancel()

                if self._tracker.is_streaming and self._tracker.pending_streaming_deliveries:
                    await self._drain_streaming_deliveries(cmd.correlation_id)
                    await self._report_progress_to_parent(cmd.parent_workflow_id)

                if deadline_task in done:
                    break
                if (
                    workflow.info().is_continue_as_new_suggested()
                    and not self._tracker.all_slices_resolved()
                    and not self._tracker.pending_streaming_deliveries
                ):
                    should_continue = True
                    break
        finally:
            if not deadline_task.done():
                deadline_task.cancel()

        if should_continue:
            workflow.continue_as_new(
                self._tracker.build_continue_as_new_input(cmd, deadline_epoch=deadline_epoch)
            )

        await self._drain_streaming_deliveries(cmd.correlation_id)
        result = self._tracker.finalize_result(active_slices)
        await self._report_progress_to_parent(cmd.parent_workflow_id, force=True)
        return result
