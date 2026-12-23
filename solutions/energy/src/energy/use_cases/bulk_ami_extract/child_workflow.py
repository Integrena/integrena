"""Isolated per-HES Child Workflow for MDM Multi-HES Historical Interval Extraction."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, TemporalError

from energy.domain.models import DeliveryMode
from energy.use_cases.bulk_ami_extract.contracts import (
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    HesVendorExtractInput,
    HesVendorExtractResultDto,
    HesVendorProgressDto,
    PlannedSliceDto,
    SliceBatchReadySignal,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
    SliceFailedSignal,
)
from temporal.contracts import WorkflowTaskQueue, egress_task_queue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_ACTIVITY_DISPATCH_SLICE = "energy.dispatch_hes_extract_slice"
_ACTIVITY_DELIVER_SLICE = "energy.deliver_silver_slice_to_mdm"

_MAX_CONCURRENT_SLICE_DISPATCHES = 16
_PROGRESS_REPORT_MIN_INTERVAL_SECONDS = 10.0


@workflow_tier(WorkflowTaskQueue.DEFAULT)
@workflow.defn(name="energy.HesVendorExtractChildWorkflow")
class HesVendorExtractChildWorkflow:
    """Isolated per-HES Child Workflow preventing Temporal's 50K history limit on multi-HES extracts."""

    def __init__(self) -> None:
        self._hes_vendor = ""
        self._requested_by_system = ""
        self._is_streaming = True
        self._expected_slice_ids: set[str] = set()
        self._initialized = False
        self._total_slices = 0
        self._dispatched_slices = 0
        self._early_ready_signals: list[SliceBatchReadySignal] = []
        self._early_failed_signals: list[SliceFailedSignal] = []
        self._ready_batches: dict[str, SliceBatchReadySignal] = {}
        self._delivered_slice_ids: set[str] = set()
        self._delivered_batch_ids: list[str] = []
        self._failed_slices: dict[str, SliceFailedSignal] = {}
        self._timed_out_slice_ids: list[str] = []
        self._pending_streaming_deliveries: list[SliceBatchReadySignal] = []
        self._last_progress_report_at: datetime | None = None

    def _accept_ready_signal(self, signal: SliceBatchReadySignal) -> None:
        if signal.slice_id not in self._expected_slice_ids:
            return
        if signal.hes_vendor.strip().lower() != self._hes_vendor:
            return
        if (
            signal.slice_id in self._ready_batches
            or signal.slice_id in self._delivered_slice_ids
            or signal.slice_id in self._failed_slices
        ):
            return
        self._ready_batches[signal.slice_id] = signal
        self._pending_streaming_deliveries.append(signal)

    def _accept_failed_signal(self, signal: SliceFailedSignal) -> None:
        if signal.slice_id not in self._expected_slice_ids:
            return
        if (
            signal.slice_id in self._ready_batches
            or signal.slice_id in self._delivered_slice_ids
            or signal.slice_id in self._failed_slices
        ):
            return
        self._failed_slices[signal.slice_id] = signal

    @workflow.signal(name="slice_batch_ready")
    def slice_batch_ready(self, signal: SliceBatchReadySignal) -> None:
        if not self._initialized:
            self._early_ready_signals.append(signal)
            return
        self._accept_ready_signal(signal)

    @workflow.signal(name="slice_failed")
    def slice_failed(self, signal: SliceFailedSignal) -> None:
        if not self._initialized:
            self._early_failed_signals.append(signal)
            return
        self._accept_failed_signal(signal)

    @workflow.query(name="progress")
    def progress(self) -> HesVendorProgressDto:
        completed = (
            len(self._delivered_slice_ids) if self._is_streaming else len(self._ready_batches)
        )
        return HesVendorProgressDto(
            hes_vendor=self._hes_vendor,
            total_slices=self._total_slices,
            dispatched_slices=self._dispatched_slices,
            completed_slices=completed,
            failed_slices=len(self._failed_slices),
            timed_out_slices=len(self._timed_out_slice_ids),
        )

    def _all_slices_resolved(self) -> bool:
        resolved = (
            self._ready_batches.keys() | self._delivered_slice_ids | self._failed_slices.keys()
        )
        return len(resolved) >= self._total_slices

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
            await parent_handle.signal("hes_progress_updated", self.progress())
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
                        correlation_id=cmd.correlation_id,
                        slice=slc,
                        callback_url=cmd.callback_url,
                    ),
                    task_queue=hes_queue,
                    start_to_close_timeout=timedelta(minutes=2),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                    result_type=DispatchSliceResultDto,
                )
                self._dispatched_slices += 1
            except ActivityError as exc:
                if (
                    slc.slice_id not in self._ready_batches
                    and slc.slice_id not in self._delivered_slice_ids
                ):
                    self._failed_slices[slc.slice_id] = SliceFailedSignal(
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
                self._delivered_slice_ids.add(signal.slice_id)
                self._delivered_batch_ids.append(deliver_res.batch_id)
            else:
                self._ready_batches.pop(signal.slice_id, None)
                self._failed_slices[signal.slice_id] = SliceFailedSignal(
                    slice_id=signal.slice_id,
                    error_code="MDM_DELIVERY_REJECTED",
                    error_detail="MDM delivery returned delivered=False",
                )
        except ActivityError as exc:
            self._ready_batches.pop(signal.slice_id, None)
            self._failed_slices[signal.slice_id] = SliceFailedSignal(
                slice_id=signal.slice_id,
                error_code="MDM_DELIVERY_FAILED",
                error_detail=str(exc),
            )

    @workflow.run
    async def run(self, cmd: HesVendorExtractInput) -> HesVendorExtractResultDto:
        self._hes_vendor = cmd.hes_vendor.strip().lower()
        self._requested_by_system = cmd.requested_by_system.strip().lower()
        self._is_streaming = cmd.delivery_mode == DeliveryMode.STREAMING.value
        self._expected_slice_ids = {s.slice_id for s in cmd.slices}
        self._total_slices = len(cmd.slices)
        self._initialized = True

        for early_ready in self._early_ready_signals:
            self._accept_ready_signal(early_ready)
        self._early_ready_signals.clear()
        for early_failed in self._early_failed_signals:
            self._accept_failed_signal(early_failed)
        self._early_failed_signals.clear()

        hes_queue = egress_task_queue(self._hes_vendor)

        sem = asyncio.Semaphore(_MAX_CONCURRENT_SLICE_DISPATCHES)
        if cmd.slices:
            await asyncio.gather(
                *(
                    self._dispatch_one_slice(sem=sem, cmd=cmd, hes_queue=hes_queue, slc=slc)
                    for slc in cmd.slices
                )
            )
        await self._report_progress_to_parent(cmd.parent_workflow_id, force=True)

        is_streaming = self._is_streaming
        deadline_task: asyncio.Task[None] = asyncio.create_task(
            workflow.sleep(max(1, cmd.sla_timeout_seconds))
        )
        try:
            while not self._all_slices_resolved() and not deadline_task.done():
                wait_task: asyncio.Task[None] = asyncio.create_task(
                    workflow.wait_condition(
                        lambda: (
                            self._all_slices_resolved()
                            or (is_streaming and bool(self._pending_streaming_deliveries))
                        )
                    )
                )
                done, _ = await workflow.wait(
                    (wait_task, deadline_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not wait_task.done():
                    wait_task.cancel()

                if is_streaming and self._pending_streaming_deliveries:
                    to_deliver = list(self._pending_streaming_deliveries)
                    self._pending_streaming_deliveries.clear()
                    for ready_sig in to_deliver:
                        await self._deliver_one_batch(cmd.correlation_id, ready_sig)
                    await self._report_progress_to_parent(cmd.parent_workflow_id)

                if deadline_task in done:
                    break
        finally:
            if not deadline_task.done():
                deadline_task.cancel()

        if is_streaming and self._pending_streaming_deliveries:
            to_deliver = list(self._pending_streaming_deliveries)
            self._pending_streaming_deliveries.clear()
            for ready_sig in to_deliver:
                await self._deliver_one_batch(cmd.correlation_id, ready_sig)

        self._timed_out_slice_ids = [
            slc.slice_id
            for slc in cmd.slices
            if slc.slice_id not in self._ready_batches
            and slc.slice_id not in self._delivered_slice_ids
            and slc.slice_id not in self._failed_slices
        ]
        ordered_ready = [
            self._ready_batches[slc.slice_id]
            for slc in cmd.slices
            if slc.slice_id in self._ready_batches and slc.slice_id not in self._failed_slices
        ]
        completed_count = len(self._delivered_slice_ids) if is_streaming else len(ordered_ready)

        await self._report_progress_to_parent(cmd.parent_workflow_id, force=True)

        return HesVendorExtractResultDto(
            hes_vendor=self._hes_vendor,
            total_slices=self._total_slices,
            completed_slices=completed_count,
            failed_slices=len(self._failed_slices),
            timed_out_slices=len(self._timed_out_slice_ids),
            delivered_batch_ids=list(self._delivered_batch_ids),
            ready_batches=ordered_ready if not is_streaming else [],
            failed_slice_ids=sorted(self._failed_slices.keys()),
            timed_out_slice_ids=list(self._timed_out_slice_ids),
        )
