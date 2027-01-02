"""Step 1 (MDM -> HES) Temporal workflow & wire DTOs for Bulk AMI Extraction."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError

from energy.domain.models import DeliveryMode, ExtractionJobStatus
from energy.domain.rules import ExtractErrorCode, PartialSlaPolicy
from temporal.contracts import WorkflowTaskQueue, egress_task_queue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

WORKFLOW_MDM_HES_EXTRACT = "energy.MdmHesExtractWorkflow"
WORKFLOW_MDM_HES_EXTRACT_RESPONSE = "energy.MdmHesExtractResponseWorkflow"

MAX_INLINE_METER_SERIALS = 5_000
MAX_INLINE_METER_SERIALS_BYTES = 1_000_000

ACTIVITY_PLAN_SLICES = "energy.resolve_and_plan_hes_slices"
ACTIVITY_LOAD_SLICE_SHARD = "energy.load_hes_extract_slice_shard"
ACTIVITY_DISPATCH_SLICE = "energy.dispatch_hes_extract_slice"
ACTIVITY_RECORD_RESPONSE = "energy.record_hes_extract_response"
ACTIVITY_DELIVER_SLICE = "energy.deliver_silver_slice_to_mdm"
ACTIVITY_DELIVER_CONSOLIDATED = "energy.deliver_consolidated_batches_to_mdm"
ACTIVITY_RECONCILE_JOB = "energy.reconcile_extraction_job"
ACTIVITY_COMPLETE_LINK = "energy.complete_extract_workflow_link"

_MAX_CONCURRENT_SLICE_DISPATCHES = 16


@dataclass(frozen=True)
class MdmExtractWorkflowInput:
    """Step 1 input to MdmHesExtractWorkflow (Claim-Check-safe: >5K meters use meter_serials_uri)."""

    correlation_id: str
    requested_by_system: str
    range_start_iso: str
    range_end_iso: str
    meter_serials: list[str] = field(default_factory=list)
    meter_serials_uri: str | None = None
    delivery_mode: str = DeliveryMode.STREAMING.value
    partial_sla_policy: str = PartialSlaPolicy.DELIVER_PARTIAL.value
    sla_timeout_seconds: int = 14_400
    slice_window_hours: int = 24
    callback_url: str | None = None
    trace_id: str | None = None

    def __post_init__(self) -> None:
        if not self.correlation_id.strip():
            raise ValueError("correlation_id must be non-empty")
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")
        try:
            DeliveryMode(self.delivery_mode)
        except ValueError as exc:
            raise ValueError(
                f"delivery_mode must be one of {[m.value for m in DeliveryMode]} "
                f"(got '{self.delivery_mode}')"
            ) from exc
        try:
            PartialSlaPolicy(self.partial_sla_policy)
        except ValueError as exc:
            raise ValueError(
                f"partial_sla_policy must be one of {[p.value for p in PartialSlaPolicy]} "
                f"(got '{self.partial_sla_policy}')"
            ) from exc
        if isinstance(self.sla_timeout_seconds, bool) or self.sla_timeout_seconds < 1:
            raise ValueError("sla_timeout_seconds must be an int >= 1")
        if isinstance(self.slice_window_hours, bool) or self.slice_window_hours < 1:
            raise ValueError("slice_window_hours must be an int >= 1")
        if len(self.meter_serials) > MAX_INLINE_METER_SERIALS:
            raise ValueError(
                f"Inline meter_serials ({len(self.meter_serials)}) exceeds Claim-Check cap "
                f"({MAX_INLINE_METER_SERIALS}); pass meter_serials_uri instead."
            )
        inline_bytes = sum(len(s.encode("utf-8")) for s in self.meter_serials)
        if inline_bytes > MAX_INLINE_METER_SERIALS_BYTES:
            raise ValueError(
                f"Inline meter_serials UTF-8 byte size ({inline_bytes} bytes) exceeds Claim-Check cap "
                f"({MAX_INLINE_METER_SERIALS_BYTES} bytes); pass meter_serials_uri instead."
            )
        if not self.meter_serials and not (
            self.meter_serials_uri and self.meter_serials_uri.strip()
        ):
            raise ValueError("Either meter_serials or meter_serials_uri must be provided")


@dataclass(frozen=True)
class PlannedSliceDto:
    """One vendor/endpoint/time-window slice referencing its meter list via Object Storage URI."""

    slice_id: str
    job_id: str
    hes_vendor: str
    hes_endpoint_key: str
    slice_start_iso: str
    slice_end_iso: str
    meter_serials_uri: str
    meter_count: int


@dataclass(frozen=True)
class VendorShardRangeDto:
    """Lightweight S3 manifest shard pointer (<100 B) for bounded Claim-Check dispatch waves."""

    hes_vendor: str
    start_index: int
    slice_count: int


@dataclass(frozen=True)
class LoadSliceShardRequestDto:
    """Activity input loading one bounded PlannedSliceDto shard from an S3 slice manifest."""

    manifest_uri: str
    hes_vendor: str
    start_index: int
    slice_count: int


@dataclass(frozen=True)
class MultiHesSlicePlanDto:
    """Output of resolve_and_plan_hes_slices activity (pure S3 Claim-Check manifest plan)."""

    job_id: str
    correlation_id: str
    unmapped_meter_count: int = 0
    unmapped_meter_serials_uri: str | None = None
    slice_manifest_uri: str | None = None
    vendor_shards: list[VendorShardRangeDto] = field(default_factory=list)
    trace_id: str | None = None


@dataclass(frozen=True)
class DispatchSliceRequestDto:
    """Activity input for dispatching one extraction slice on a per-HES rate-limited queue."""

    correlation_id: str
    slice: PlannedSliceDto
    callback_url: str | None = None
    trace_id: str | None = None


@dataclass(frozen=True)
class DispatchSliceResultDto:
    """Activity output after dispatching an extraction slice to a vendor HES."""

    slice_id: str
    hes_vendor: str
    external_request_id: str
    delivery_ledger_id: str


@dataclass(frozen=True)
class ReadySliceBatchDto:
    """Claim-Check pointer to one normalized Silver batch ready for MDM delivery."""

    slice_id: str
    batch_id: str
    silver_uri: str
    record_count: int
    payload_sha256: str
    hes_vendor: str


@dataclass(frozen=True)
class SliceDeliverRequestDto:
    """Activity input to deliver a normalized Silver batch to downstream MDM."""

    correlation_id: str
    requested_by_system: str
    slice_id: str
    batch_id: str
    silver_uri: str
    record_count: int
    payload_sha256: str
    hes_vendor: str
    trace_id: str | None = None

    def __post_init__(self) -> None:
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")


@dataclass(frozen=True)
class ConsolidatedDeliverRequestDto:
    """Activity input delivering all ready multi-HES Silver batches in CONSOLIDATED mode."""

    correlation_id: str
    requested_by_system: str
    job_id: str
    batches: list[ReadySliceBatchDto]
    trace_id: str | None = None

    def __post_init__(self) -> None:
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")


@dataclass(frozen=True)
class SliceDeliverResultDto:
    """Activity output confirming idempotent MDM delivery."""

    slice_id: str
    batch_id: str
    delivery_ledger_id: str
    external_ack_id: str | None
    delivered: bool


@dataclass(frozen=True)
class ReconcileExtractJobRequestDto:
    """Activity input recording failed/timed-out slices and reconciling ExtractionJob state."""

    job_id: str
    correlation_id: str
    failed_slice_ids: list[str] = field(default_factory=list)
    timed_out_slice_ids: list[str] = field(default_factory=list)
    failure_error_code: str = ExtractErrorCode.SLICE_FAILED.value
    failure_error_detail: str = "Marked failed during extraction job reconciliation."


@dataclass(frozen=True)
class ExtractJobSummaryDto:
    """Final output of Step 1 MdmHesExtractWorkflow (closes immediately after dispatch)."""

    job_id: str
    correlation_id: str
    status: str
    total_slices: int
    dispatched_slices: int
    failed_slices: int
    unmapped_meter_count: int
    trace_id: str | None = None


@dataclass(frozen=True)
class MdmExtractResponseWorkflowInput:
    """Step 2 input to MdmHesExtractResponseWorkflow triggered when HES data/failure arrives."""

    slice_id: str
    hes_vendor: str
    batch_id: str = ""
    silver_uri: str = ""
    record_count: int = 0
    payload_sha256: str = ""
    correlation_id: str = ""
    trace_id: str | None = None
    failed: bool = False
    error_code: str | None = None
    error_detail: str | None = None


@dataclass(frozen=True)
class RecordExtractResponseRequestDto:
    """Activity input recording an inbound HES response and computing the Step 2 delivery action."""

    response: MdmExtractResponseWorkflowInput
    child_workflow_id: str


@dataclass(frozen=True)
class RecordExtractResponseResultDto:
    """Atomic Step 2 routing outcome returned by record_hes_extract_response activity."""

    job_id: str
    slice_id: str
    correlation_id: str
    requested_by_system: str
    action: str
    job_status: str
    slice_status: str
    trace_id: str | None = None
    consolidated_batches: list[ReadySliceBatchDto] = field(default_factory=list)
    workflow_link_id: str | None = None


@dataclass(frozen=True)
class CompleteExtractLinkRequestDto:
    """Activity input updating the terminal WorkflowLink status after Step 2 completes."""

    child_workflow_id: str
    succeeded: bool


@dataclass(frozen=True)
class MdmExtractResponseOutcomeDto:
    """Final output of Step 2 MdmHesExtractResponseWorkflow."""

    job_id: str
    slice_id: str
    batch_id: str
    slice_status: str
    job_status: str
    delivered_slice_ids: list[str] = field(default_factory=list)
    trace_id: str | None = None


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(
        ACTIVITY_PLAN_SLICES,
        ACTIVITY_LOAD_SLICE_SHARD,
        ACTIVITY_RECONCILE_JOB,
    ),
)
@workflow.defn(name=WORKFLOW_MDM_HES_EXTRACT)
class MdmHesExtractWorkflow:
    """Step 1 (MDM -> HES): Plan slices, register WorkflowLinks, dispatch per-HES queues, close."""

    async def _dispatch_one_slice(
        self,
        *,
        sem: asyncio.Semaphore,
        correlation_id: str,
        trace_id: str | None,
        callback_url: str | None,
        slc: PlannedSliceDto,
    ) -> tuple[str, bool]:
        hes_queue = egress_task_queue(slc.hes_vendor.strip().lower())
        async with sem:
            try:
                await workflow.execute_activity(
                    ACTIVITY_DISPATCH_SLICE,
                    DispatchSliceRequestDto(
                        correlation_id=correlation_id,
                        slice=slc,
                        callback_url=callback_url,
                        trace_id=trace_id,
                    ),
                    task_queue=hes_queue,
                    start_to_close_timeout=timedelta(minutes=2),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                    result_type=DispatchSliceResultDto,
                )
                return slc.slice_id, True
            except ActivityError:
                return slc.slice_id, False

    @workflow.run
    async def run(self, cmd: MdmExtractWorkflowInput) -> ExtractJobSummaryDto:
        correlation_id = cmd.correlation_id.strip()
        plan: MultiHesSlicePlanDto = await workflow.execute_activity(
            ACTIVITY_PLAN_SLICES,
            cmd,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_activity_retry_policy(maximum_attempts=3),
            result_type=MultiHesSlicePlanDto,
        )

        total_slices = 0
        dispatched_slices = 0
        failed_slice_ids: list[str] = []

        if plan.slice_manifest_uri and plan.vendor_shards:
            sem = asyncio.Semaphore(_MAX_CONCURRENT_SLICE_DISPATCHES)
            for shard in plan.vendor_shards:
                if shard.slice_count <= 0:
                    continue
                shard_slices: list[PlannedSliceDto] = await workflow.execute_activity(
                    ACTIVITY_LOAD_SLICE_SHARD,
                    LoadSliceShardRequestDto(
                        manifest_uri=plan.slice_manifest_uri,
                        hes_vendor=shard.hes_vendor,
                        start_index=shard.start_index,
                        slice_count=shard.slice_count,
                    ),
                    task_queue=WorkflowTaskQueue.DEFAULT.value,
                    start_to_close_timeout=timedelta(minutes=2),
                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                    result_type=list[PlannedSliceDto],
                )
                total_slices += len(shard_slices)
                outcomes = await asyncio.gather(
                    *(
                        self._dispatch_one_slice(
                            sem=sem,
                            correlation_id=correlation_id,
                            trace_id=plan.trace_id,
                            callback_url=cmd.callback_url,
                            slc=slc,
                        )
                        for slc in shard_slices
                    )
                )
                for slice_id, ok in outcomes:
                    if ok:
                        dispatched_slices += 1
                    else:
                        failed_slice_ids.append(slice_id)

        job_status = ExtractionJobStatus.RUNNING.value
        if total_slices == 0 or failed_slice_ids:
            job_status = await workflow.execute_activity(
                ACTIVITY_RECONCILE_JOB,
                ReconcileExtractJobRequestDto(
                    job_id=plan.job_id,
                    correlation_id=correlation_id,
                    failed_slice_ids=sorted(set(failed_slice_ids)),
                    failure_error_code=ExtractErrorCode.HES_DISPATCH_FAILED.value,
                    failure_error_detail="HES extract slice dispatch failed in Step 1.",
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(minutes=2),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=str,
            )

        return ExtractJobSummaryDto(
            job_id=plan.job_id,
            correlation_id=correlation_id,
            status=job_status,
            total_slices=total_slices,
            dispatched_slices=dispatched_slices,
            failed_slices=len(failed_slice_ids),
            unmapped_meter_count=plan.unmapped_meter_count,
            trace_id=plan.trace_id,
        )


__all__ = [
    "ACTIVITY_COMPLETE_LINK",
    "ACTIVITY_DELIVER_CONSOLIDATED",
    "ACTIVITY_DELIVER_SLICE",
    "ACTIVITY_DISPATCH_SLICE",
    "ACTIVITY_LOAD_SLICE_SHARD",
    "ACTIVITY_PLAN_SLICES",
    "ACTIVITY_RECONCILE_JOB",
    "ACTIVITY_RECORD_RESPONSE",
    "MAX_INLINE_METER_SERIALS",
    "MAX_INLINE_METER_SERIALS_BYTES",
    "WORKFLOW_MDM_HES_EXTRACT",
    "WORKFLOW_MDM_HES_EXTRACT_RESPONSE",
    "CompleteExtractLinkRequestDto",
    "ConsolidatedDeliverRequestDto",
    "DispatchSliceRequestDto",
    "DispatchSliceResultDto",
    "ExtractJobSummaryDto",
    "LoadSliceShardRequestDto",
    "MdmExtractResponseOutcomeDto",
    "MdmExtractResponseWorkflowInput",
    "MdmExtractWorkflowInput",
    "MdmHesExtractWorkflow",
    "MultiHesSlicePlanDto",
    "PlannedSliceDto",
    "ReadySliceBatchDto",
    "ReconcileExtractJobRequestDto",
    "RecordExtractResponseRequestDto",
    "RecordExtractResponseResultDto",
    "SliceDeliverRequestDto",
    "SliceDeliverResultDto",
    "VendorShardRangeDto",
]
