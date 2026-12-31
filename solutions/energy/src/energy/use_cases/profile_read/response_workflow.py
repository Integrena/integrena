"""Connected async response workflows (4 HESDB + 4 Meter) and 60s expiry sweep for Profile Reads."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from energy.use_cases.profile_read.contracts import (
    ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,
    ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS,
    WORKFLOW_BILLING_HESDB_RESPONSE,
    WORKFLOW_BILLING_METER_RESPONSE,
    WORKFLOW_DAILY_LOAD_HESDB_RESPONSE,
    WORKFLOW_DAILY_LOAD_METER_RESPONSE,
    WORKFLOW_DELTA_LOAD_HESDB_RESPONSE,
    WORKFLOW_DELTA_LOAD_METER_RESPONSE,
    WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE,
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
    ProcessProfileReadCallbackInput,
    ProcessProfileReadCallbackOutcomeDto,
    ProfileReadCallbackWorkflowInput,
    ProfileReadExpirySweepInput,
    ProfileReadExpirySweepOutcomeDto,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import workflow_tier

_CALLBACK_ACTIVITY_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
)


async def _execute_callback_workflow(
    payload: ProfileReadCallbackWorkflowInput,
) -> ProcessProfileReadCallbackOutcomeDto:
    info = workflow.info()
    result: ProcessProfileReadCallbackOutcomeDto = await workflow.execute_activity(
        ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,
        ProcessProfileReadCallbackInput(
            child_workflow_id=info.workflow_id,
            child_workflow_type=info.workflow_type,
            callback=payload,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(minutes=2),
        retry_policy=_CALLBACK_ACTIVITY_RETRY,
        result_type=ProcessProfileReadCallbackOutcomeDto,
    )
    return result


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE)
class InstantaneousHesdbProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_INSTANTANEOUS_METER_RESPONSE)
class InstantaneousMeterProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_DAILY_LOAD_HESDB_RESPONSE)
class DailyLoadHesdbProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_DAILY_LOAD_METER_RESPONSE)
class DailyLoadMeterProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_DELTA_LOAD_HESDB_RESPONSE)
class DeltaLoadHesdbProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_DELTA_LOAD_METER_RESPONSE)
class DeltaLoadMeterProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_BILLING_HESDB_RESPONSE)
class BillingHesdbProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,)
)
@workflow.defn(name=WORKFLOW_BILLING_METER_RESPONSE)
class BillingMeterProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadCallbackWorkflowInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        return await _execute_callback_workflow(payload)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT, required_activities=(ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS,)
)
@workflow.defn(name=WORKFLOW_PROFILE_READ_EXPIRY_SWEEP)
class ProfileReadExpirySweepWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadExpirySweepInput | None = None
    ) -> ProfileReadExpirySweepOutcomeDto:
        effective = payload or ProfileReadExpirySweepInput()
        result: ProfileReadExpirySweepOutcomeDto = await workflow.execute_activity(
            ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS,
            effective,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=_CALLBACK_ACTIVITY_RETRY,
            result_type=ProfileReadExpirySweepOutcomeDto,
        )
        return result


PROFILE_READ_RESPONSE_WORKFLOW_CLASSES = (
    InstantaneousHesdbProfileResponseWorkflow,
    InstantaneousMeterProfileResponseWorkflow,
    DailyLoadHesdbProfileResponseWorkflow,
    DailyLoadMeterProfileResponseWorkflow,
    DeltaLoadHesdbProfileResponseWorkflow,
    DeltaLoadMeterProfileResponseWorkflow,
    BillingHesdbProfileResponseWorkflow,
    BillingMeterProfileResponseWorkflow,
    ProfileReadExpirySweepWorkflow,
)

__all__ = [
    "PROFILE_READ_RESPONSE_WORKFLOW_CLASSES",
    "BillingHesdbProfileResponseWorkflow",
    "BillingMeterProfileResponseWorkflow",
    "DailyLoadHesdbProfileResponseWorkflow",
    "DailyLoadMeterProfileResponseWorkflow",
    "DeltaLoadHesdbProfileResponseWorkflow",
    "DeltaLoadMeterProfileResponseWorkflow",
    "InstantaneousHesdbProfileResponseWorkflow",
    "InstantaneousMeterProfileResponseWorkflow",
    "ProfileReadExpirySweepWorkflow",
]
