"""Deterministic state tracker for HesVendorExtractChildWorkflow."""

from __future__ import annotations

from energy.use_cases.bulk_ami_extract.contracts import (
    HesVendorExtractInput,
    HesVendorExtractResultDto,
    HesVendorProgressDto,
    PlannedSliceDto,
    SliceBatchReadySignal,
    SliceFailedSignal,
)


class HesVendorSliceTracker:
    """Pure deterministic state machine tracking signals, deliveries, and continue_as_new state."""

    def __init__(self) -> None:
        self.hes_vendor = ""
        self.shard_start_index = 0
        self.is_streaming = True
        self.expected_slice_ids: set[str] = set()
        self.initialized = False
        self.total_slices = 0
        self.dispatched_slice_ids: set[str] = set()
        self.early_ready_signals: list[SliceBatchReadySignal] = []
        self.early_failed_signals: list[SliceFailedSignal] = []
        self.ready_batches: dict[str, SliceBatchReadySignal] = {}
        self.delivered_slice_ids: set[str] = set()
        self.delivered_batch_ids: list[str] = []
        self.failed_slices: dict[str, SliceFailedSignal] = {}
        self.timed_out_slice_ids: list[str] = []
        self.pending_streaming_deliveries: list[SliceBatchReadySignal] = []

    def initialize(
        self,
        *,
        hes_vendor: str,
        is_streaming: bool,
        active_slices: list[PlannedSliceDto],
        cmd: HesVendorExtractInput,
    ) -> None:
        self.hes_vendor = hes_vendor
        self.shard_start_index = cmd.shard_start_index
        self.is_streaming = is_streaming
        self.expected_slice_ids = {s.slice_id for s in active_slices}
        self.total_slices = len(active_slices)
        self.dispatched_slice_ids.update(cmd.dispatched_slice_ids)
        self.delivered_slice_ids.update(cmd.delivered_slice_ids)
        self.delivered_batch_ids.extend(cmd.delivered_batch_ids)
        for rb in cmd.ready_batches:
            self.ready_batches[rb.slice_id] = rb
        for fs in cmd.failed_slices:
            self.failed_slices[fs.slice_id] = fs
        self.initialized = True
        for early_ready in self.early_ready_signals:
            self.accept_ready_signal(early_ready)
        self.early_ready_signals.clear()
        for early_failed in self.early_failed_signals:
            self.accept_failed_signal(early_failed)
        self.early_failed_signals.clear()

    def accept_ready_signal(self, signal: SliceBatchReadySignal) -> None:
        if not self.initialized:
            self.early_ready_signals.append(signal)
            return
        if signal.slice_id not in self.expected_slice_ids:
            return
        if signal.hes_vendor.strip().lower() != self.hes_vendor:
            return
        if (
            signal.slice_id in self.ready_batches
            or signal.slice_id in self.delivered_slice_ids
            or signal.slice_id in self.failed_slices
        ):
            return
        self.ready_batches[signal.slice_id] = signal
        if self.is_streaming:
            self.pending_streaming_deliveries.append(signal)

    def accept_failed_signal(self, signal: SliceFailedSignal) -> None:
        if not self.initialized:
            self.early_failed_signals.append(signal)
            return
        if signal.slice_id not in self.expected_slice_ids:
            return
        if (
            signal.slice_id in self.ready_batches
            or signal.slice_id in self.delivered_slice_ids
            or signal.slice_id in self.failed_slices
        ):
            return
        self.failed_slices[signal.slice_id] = signal

    def all_slices_resolved(self) -> bool:
        resolved = self.ready_batches.keys() | self.delivered_slice_ids | self.failed_slices.keys()
        return len(resolved) >= self.total_slices

    def progress(self) -> HesVendorProgressDto:
        completed = len(self.delivered_slice_ids) if self.is_streaming else len(self.ready_batches)
        return HesVendorProgressDto(
            hes_vendor=self.hes_vendor,
            total_slices=self.total_slices,
            dispatched_slices=len(self.dispatched_slice_ids),
            completed_slices=completed,
            failed_slices=len(self.failed_slices),
            timed_out_slices=len(self.timed_out_slice_ids),
            shard_start_index=self.shard_start_index,
        )

    def build_continue_as_new_input(
        self, cmd: HesVendorExtractInput, *, deadline_epoch: float
    ) -> HesVendorExtractInput:
        return HesVendorExtractInput(
            parent_workflow_id=cmd.parent_workflow_id,
            job_id=cmd.job_id,
            correlation_id=cmd.correlation_id,
            requested_by_system=cmd.requested_by_system,
            hes_vendor=self.hes_vendor,
            slice_manifest_uri=cmd.slice_manifest_uri,
            shard_start_index=cmd.shard_start_index,
            shard_slice_count=cmd.shard_slice_count,
            delivery_mode=cmd.delivery_mode,
            sla_timeout_seconds=cmd.sla_timeout_seconds,
            callback_url=cmd.callback_url,
            dispatched_slice_ids=sorted(self.dispatched_slice_ids),
            delivered_slice_ids=sorted(self.delivered_slice_ids),
            delivered_batch_ids=list(self.delivered_batch_ids),
            ready_batches=list(self.ready_batches.values()),
            failed_slices=list(self.failed_slices.values()),
            deadline_epoch_seconds=deadline_epoch,
        )

    def finalize_result(self, active_slices: list[PlannedSliceDto]) -> HesVendorExtractResultDto:
        self.timed_out_slice_ids = [
            slc.slice_id
            for slc in active_slices
            if slc.slice_id not in self.ready_batches
            and slc.slice_id not in self.delivered_slice_ids
            and slc.slice_id not in self.failed_slices
        ]
        ordered_ready = [
            self.ready_batches[slc.slice_id]
            for slc in active_slices
            if slc.slice_id in self.ready_batches and slc.slice_id not in self.failed_slices
        ]
        completed_count = len(self.delivered_slice_ids) if self.is_streaming else len(ordered_ready)
        return HesVendorExtractResultDto(
            hes_vendor=self.hes_vendor,
            total_slices=self.total_slices,
            completed_slices=completed_count,
            failed_slices=len(self.failed_slices),
            timed_out_slices=len(self.timed_out_slice_ids),
            delivered_batch_ids=list(self.delivered_batch_ids),
            ready_batches=ordered_ready if not self.is_streaming else [],
            failed_slice_ids=sorted(self.failed_slices.keys()),
            timed_out_slice_ids=list(self.timed_out_slice_ids),
        )
