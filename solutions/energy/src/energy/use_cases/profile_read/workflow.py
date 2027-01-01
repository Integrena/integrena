"""Temporal workflow DTOs, names & deterministic orchestration for HES Profile Reads."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, timedelta
from enum import StrEnum

from temporalio import workflow
from temporalio.common import RetryPolicy

from command_dispatch.chunk_planner import (
    UNBOUND_TARGET_BUCKET,
    compute_wake_sleep_seconds,
    resolve_egress_queue,
)
from energy.domain.models.profile_read_enums import DEFAULT_PROFILE_READ_POLICY_KEY
from temporal.contracts import WorkflowTaskQueue

WORKFLOW_INSTANTANEOUS_HESDB = "energy.InstantaneousHesdbProfileReadWorkflow"
WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE = "energy.InstantaneousHesdbProfileResponseWorkflow"
WORKFLOW_INSTANTANEOUS_METER = "energy.InstantaneousMeterProfileReadWorkflow"
WORKFLOW_INSTANTANEOUS_METER_RESPONSE = "energy.InstantaneousMeterProfileResponseWorkflow"
WORKFLOW_DAILY_LOAD_HESDB = "energy.DailyLoadHesdbProfileReadWorkflow"
WORKFLOW_DAILY_LOAD_HESDB_RESPONSE = "energy.DailyLoadHesdbProfileResponseWorkflow"
WORKFLOW_DAILY_LOAD_METER = "energy.DailyLoadMeterProfileReadWorkflow"
WORKFLOW_DAILY_LOAD_METER_RESPONSE = "energy.DailyLoadMeterProfileResponseWorkflow"
WORKFLOW_DELTA_LOAD_HESDB = "energy.DeltaLoadHesdbProfileReadWorkflow"
WORKFLOW_DELTA_LOAD_HESDB_RESPONSE = "energy.DeltaLoadHesdbProfileResponseWorkflow"
WORKFLOW_DELTA_LOAD_METER = "energy.DeltaLoadMeterProfileReadWorkflow"
WORKFLOW_DELTA_LOAD_METER_RESPONSE = "energy.DeltaLoadMeterProfileResponseWorkflow"
WORKFLOW_BILLING_HESDB = "energy.BillingHesdbProfileReadWorkflow"
WORKFLOW_BILLING_HESDB_RESPONSE = "energy.BillingHesdbProfileResponseWorkflow"
WORKFLOW_BILLING_METER = "energy.BillingMeterProfileReadWorkflow"
WORKFLOW_BILLING_METER_RESPONSE = "energy.BillingMeterProfileResponseWorkflow"

ACTIVITY_LOAD_DUE_PROFILE_CHUNK = "energy.profile_read.load_due_chunk"
ACTIVITY_EXECUTE_PROFILE_CHUNK = "energy.profile_read.execute_profile_chunk"
ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES = "energy.profile_read.publish_expired_outcomes"
ACTIVITY_FINALIZE_PROFILE_BATCH = "energy.profile_read.finalize_batch"
ACTIVITY_PROCESS_PROFILE_READ_RESPONSE = "energy.profile_read.process_inbound_response"

UNBOUND_VENDOR_BUCKET = UNBOUND_TARGET_BUCKET
DEFAULT_CHUNK_SIZE = 250
CONTINUE_AS_NEW_ROUND_THRESHOLD = 200


class ProfileReadInboundOutcome(StrEnum):
    """Canonical outcome codes returned by inbound HES profile response processing."""

    SUCCESS = "SUCCESS"
    NOT_FOUND = "NOT_FOUND"
    INVALID_PAYLOAD = "INVALID_PAYLOAD"
    DUPLICATE_IGNORED = "DUPLICATE_IGNORED"
    LATE_SUPPRESSED = "LATE_SUPPRESSED"
    COMMAND_NOT_FOUND = "COMMAND_NOT_FOUND"
    BATCH_NOT_FOUND = "BATCH_NOT_FOUND"


@dataclass(frozen=True)
class ProfileReadBatchWorkflowInput:
    """Compact Claim-Check workflow payload (< 500 bytes)."""

    batch_id: str
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ProfileReadResponseWorkflowInput:
    """Claim-Check input dispatched by Root-1 Ingress for inbound HES profile payloads."""

    raw_event_id: str
    trace_id: str
    correlation_id: str | None = None
    endpoint_slug: str = ""
    event_name: str = ""
    bronze_uri: str | None = None
    connection_id: str | None = None
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ProcessProfileReadResponseInput:
    """Activity input passing workflow execution identity + Claim-Check payload."""

    child_workflow_id: str
    child_workflow_type: str
    request: ProfileReadResponseWorkflowInput


@dataclass(frozen=True)
class ProcessProfileReadResponseOutcomeDto:
    """Structured outcome returned by inbound profile response workflows."""

    outcome: str
    parent_workflow_id: str | None = None
    command_id: str | None = None
    batch_id: str | None = None
    records_published: int = 0


@dataclass(frozen=True)
class LoadDueProfileChunkInput:
    batch_id: str
    now_iso_utc: str
    limit: int = DEFAULT_CHUNK_SIZE


@dataclass(frozen=True)
class VendorCommandGroupDto:
    vendor: str
    command_ids: tuple[str, ...]


@dataclass(frozen=True)
class LoadDueProfileChunkResult:
    expired_command_ids: tuple[str, ...]
    vendor_groups: tuple[VendorCommandGroupDto, ...]
    next_wake_iso_utc: str | None
    has_unfinished_commands: bool


@dataclass(frozen=True)
class ExecuteProfileChunkInput:
    batch_id: str
    vendor: str
    command_ids: tuple[str, ...]
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ExecuteProfileChunkResult:
    processed_count: int
    terminal_count: int
    retry_scheduled_count: int
    awaiting_response_count: int = 0


@dataclass(frozen=True)
class PublishExpiredOutcomesInput:
    batch_id: str
    command_ids: tuple[str, ...]
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class FinalizeProfileBatchInput:
    batch_id: str


@dataclass(frozen=True)
class ProfileReadBatchOutcomeDto:
    batch_id: str
    status: str
    total_devices: int
    succeeded_count: int
    partial_count: int
    no_data_count: int
    failed_count: int
    expired_count: int


DEFAULT_ACTIVITY_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
)

REQUIRED_DISPATCH_ACTIVITIES: tuple[str, ...] = (
    ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
    ACTIVITY_FINALIZE_PROFILE_BATCH,
)

REQUIRED_RESPONSE_ACTIVITIES: tuple[str, ...] = (ACTIVITY_PROCESS_PROFILE_READ_RESPONSE,)


def egress_queue_for_vendor(vendor: str) -> str:
    """Resolve the vendor-isolated egress task queue (or DEFAULT when unbound)."""
    return resolve_egress_queue(
        vendor,
        default_queue=WorkflowTaskQueue.DEFAULT.value,
        unbound_bucket=UNBOUND_VENDOR_BUCKET,
    )


async def _dispatch_vendor_groups(
    *,
    batch_id: str,
    policy_key: str,
    groups: tuple[VendorCommandGroupDto, ...],
) -> list[ExecuteProfileChunkResult]:
    tasks = [
        workflow.execute_activity(
            ACTIVITY_EXECUTE_PROFILE_CHUNK,
            ExecuteProfileChunkInput(
                batch_id=batch_id,
                vendor=group.vendor,
                command_ids=group.command_ids,
                policy_key=policy_key,
            ),
            task_queue=egress_queue_for_vendor(group.vendor),
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=90),
            retry_policy=DEFAULT_ACTIVITY_RETRY,
            result_type=ExecuteProfileChunkResult,
        )
        for group in groups
    ]
    return list(await asyncio.gather(*tasks))


async def execute_profile_read_orchestration(
    payload: ProfileReadBatchWorkflowInput,
) -> ProfileReadBatchOutcomeDto:
    """Deterministic multi-device profile read batch loop shared across all 8 send workflows."""
    rounds_completed = 0
    while True:
        now_utc = workflow.now().astimezone(UTC)
        chunk = await workflow.execute_activity(
            ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
            LoadDueProfileChunkInput(
                batch_id=payload.batch_id,
                now_iso_utc=now_utc.isoformat(),
                limit=DEFAULT_CHUNK_SIZE,
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=DEFAULT_ACTIVITY_RETRY,
            result_type=LoadDueProfileChunkResult,
        )

        if chunk.expired_command_ids:
            await workflow.execute_activity(
                ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
                PublishExpiredOutcomesInput(
                    batch_id=payload.batch_id,
                    command_ids=chunk.expired_command_ids,
                    policy_key=payload.policy_key,
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=120),
                retry_policy=DEFAULT_ACTIVITY_RETRY,
            )

        if chunk.vendor_groups:
            await _dispatch_vendor_groups(
                batch_id=payload.batch_id,
                policy_key=payload.policy_key,
                groups=chunk.vendor_groups,
            )

        rounds_completed += 1

        if (
            not chunk.has_unfinished_commands
            and not chunk.vendor_groups
            and not chunk.expired_command_ids
        ):
            break

        if rounds_completed >= CONTINUE_AS_NEW_ROUND_THRESHOLD:
            workflow.continue_as_new(payload)

        if not chunk.vendor_groups and not chunk.expired_command_ids:
            if chunk.next_wake_iso_utc is None:
                break
            sleep_seconds = compute_wake_sleep_seconds(
                chunk.next_wake_iso_utc,
                now_utc=workflow.now().astimezone(UTC),
            )
            await workflow.sleep(timedelta(seconds=sleep_seconds))

    outcome: ProfileReadBatchOutcomeDto = await workflow.execute_activity(
        ACTIVITY_FINALIZE_PROFILE_BATCH,
        FinalizeProfileBatchInput(batch_id=payload.batch_id),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(seconds=60),
        retry_policy=DEFAULT_ACTIVITY_RETRY,
        result_type=ProfileReadBatchOutcomeDto,
    )
    return outcome


async def execute_profile_response_workflow(
    payload: ProfileReadResponseWorkflowInput,
) -> ProcessProfileReadResponseOutcomeDto:
    """Shared deterministic runner for inbound HES profile response workflows."""
    info = workflow.info()
    result: ProcessProfileReadResponseOutcomeDto = await workflow.execute_activity(
        ACTIVITY_PROCESS_PROFILE_READ_RESPONSE,
        ProcessProfileReadResponseInput(
            child_workflow_id=info.workflow_id,
            child_workflow_type=info.workflow_type,
            request=payload,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(minutes=2),
        retry_policy=DEFAULT_ACTIVITY_RETRY,
        result_type=ProcessProfileReadResponseOutcomeDto,
    )
    return result


__all__ = [
    "ACTIVITY_EXECUTE_PROFILE_CHUNK",
    "ACTIVITY_FINALIZE_PROFILE_BATCH",
    "ACTIVITY_LOAD_DUE_PROFILE_CHUNK",
    "ACTIVITY_PROCESS_PROFILE_READ_RESPONSE",
    "ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES",
    "CONTINUE_AS_NEW_ROUND_THRESHOLD",
    "DEFAULT_ACTIVITY_RETRY",
    "DEFAULT_CHUNK_SIZE",
    "REQUIRED_DISPATCH_ACTIVITIES",
    "REQUIRED_RESPONSE_ACTIVITIES",
    "UNBOUND_VENDOR_BUCKET",
    "WORKFLOW_BILLING_HESDB",
    "WORKFLOW_BILLING_HESDB_RESPONSE",
    "WORKFLOW_BILLING_METER",
    "WORKFLOW_BILLING_METER_RESPONSE",
    "WORKFLOW_DAILY_LOAD_HESDB",
    "WORKFLOW_DAILY_LOAD_HESDB_RESPONSE",
    "WORKFLOW_DAILY_LOAD_METER",
    "WORKFLOW_DAILY_LOAD_METER_RESPONSE",
    "WORKFLOW_DELTA_LOAD_HESDB",
    "WORKFLOW_DELTA_LOAD_HESDB_RESPONSE",
    "WORKFLOW_DELTA_LOAD_METER",
    "WORKFLOW_DELTA_LOAD_METER_RESPONSE",
    "WORKFLOW_INSTANTANEOUS_HESDB",
    "WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE",
    "WORKFLOW_INSTANTANEOUS_METER",
    "WORKFLOW_INSTANTANEOUS_METER_RESPONSE",
    "ExecuteProfileChunkInput",
    "ExecuteProfileChunkResult",
    "FinalizeProfileBatchInput",
    "LoadDueProfileChunkInput",
    "LoadDueProfileChunkResult",
    "ProcessProfileReadResponseInput",
    "ProcessProfileReadResponseOutcomeDto",
    "ProfileReadBatchOutcomeDto",
    "ProfileReadBatchWorkflowInput",
    "ProfileReadInboundOutcome",
    "ProfileReadResponseWorkflowInput",
    "PublishExpiredOutcomesInput",
    "VendorCommandGroupDto",
    "egress_queue_for_vendor",
    "execute_profile_read_orchestration",
    "execute_profile_response_workflow",
]
