"""8 thin deterministic Temporal use-case workflows sharing one reusable HES Profile Read engine."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from energy.use_cases.profile_read.contracts import (
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    ACTIVITY_FINALIZE_PROFILE_BATCH,
    ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
    ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
    CONTINUE_AS_NEW_ROUND_THRESHOLD,
    DEFAULT_CHUNK_SIZE,
    UNBOUND_VENDOR_BUCKET,
    WORKFLOW_BILLING_HESDB,
    WORKFLOW_BILLING_METER,
    WORKFLOW_DAILY_LOAD_HESDB,
    WORKFLOW_DAILY_LOAD_METER,
    WORKFLOW_DELTA_LOAD_HESDB,
    WORKFLOW_DELTA_LOAD_METER,
    WORKFLOW_INSTANTANEOUS_HESDB,
    WORKFLOW_INSTANTANEOUS_METER,
    ExecuteProfileChunkInput,
    ExecuteProfileChunkResult,
    FinalizeProfileBatchInput,
    LoadDueProfileChunkInput,
    LoadDueProfileChunkResult,
    ProfileReadBatchOutcomeDto,
    ProfileReadBatchWorkflowInput,
    PublishExpiredOutcomesInput,
    VendorCommandGroupDto,
)
from temporal.contracts import WorkflowTaskQueue, egress_task_queue
from temporal.registry import workflow_tier

_DEFAULT_ACTIVITY_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
)

_REQUIRED_ACTIVITIES = (
    ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
    ACTIVITY_FINALIZE_PROFILE_BATCH,
)


def _egress_queue_for_vendor(vendor: str) -> str:
    clean = vendor.strip().lower()
    if not clean or clean == UNBOUND_VENDOR_BUCKET:
        return WorkflowTaskQueue.DEFAULT.value
    return egress_task_queue(clean)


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
            task_queue=_egress_queue_for_vendor(group.vendor),
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=90),
            retry_policy=_DEFAULT_ACTIVITY_RETRY,
            result_type=ExecuteProfileChunkResult,
        )
        for group in groups
    ]
    return list(await asyncio.gather(*tasks))


async def execute_profile_read_orchestration(
    payload: ProfileReadBatchWorkflowInput,
) -> ProfileReadBatchOutcomeDto:
    """Shared deterministic multi-device profile read engine reused by all 8 use-case workflows."""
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
            retry_policy=_DEFAULT_ACTIVITY_RETRY,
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
                retry_policy=_DEFAULT_ACTIVITY_RETRY,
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
            wake_at = datetime.fromisoformat(chunk.next_wake_iso_utc).astimezone(UTC)
            current = workflow.now().astimezone(UTC)
            sleep_seconds = max(1.0, (wake_at - current).total_seconds())
            await workflow.sleep(timedelta(seconds=sleep_seconds))

    outcome: ProfileReadBatchOutcomeDto = await workflow.execute_activity(
        ACTIVITY_FINALIZE_PROFILE_BATCH,
        FinalizeProfileBatchInput(batch_id=payload.batch_id),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(seconds=60),
        retry_policy=_DEFAULT_ACTIVITY_RETRY,
        result_type=ProfileReadBatchOutcomeDto,
    )
    return outcome


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_INSTANTANEOUS_HESDB)
class InstantaneousHesdbProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_INSTANTANEOUS_METER)
class InstantaneousMeterProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_DAILY_LOAD_HESDB)
class DailyLoadHesdbProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_DAILY_LOAD_METER)
class DailyLoadMeterProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_DELTA_LOAD_HESDB)
class DeltaLoadHesdbProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_DELTA_LOAD_METER)
class DeltaLoadMeterProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_BILLING_HESDB)
class BillingHesdbProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=_REQUIRED_ACTIVITIES)
@workflow.defn(name=WORKFLOW_BILLING_METER)
class BillingMeterProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


PROFILE_READ_WORKFLOW_CLASSES = (
    InstantaneousHesdbProfileReadWorkflow,
    InstantaneousMeterProfileReadWorkflow,
    DailyLoadHesdbProfileReadWorkflow,
    DailyLoadMeterProfileReadWorkflow,
    DeltaLoadHesdbProfileReadWorkflow,
    DeltaLoadMeterProfileReadWorkflow,
    BillingHesdbProfileReadWorkflow,
    BillingMeterProfileReadWorkflow,
)

__all__ = [
    "PROFILE_READ_WORKFLOW_CLASSES",
    "BillingHesdbProfileReadWorkflow",
    "BillingMeterProfileReadWorkflow",
    "DailyLoadHesdbProfileReadWorkflow",
    "DailyLoadMeterProfileReadWorkflow",
    "DeltaLoadHesdbProfileReadWorkflow",
    "DeltaLoadMeterProfileReadWorkflow",
    "InstantaneousHesdbProfileReadWorkflow",
    "InstantaneousMeterProfileReadWorkflow",
    "execute_profile_read_orchestration",
]
