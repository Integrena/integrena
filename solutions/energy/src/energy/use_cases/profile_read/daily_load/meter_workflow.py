"""Daily Load Profile Read (Meter) Temporal workflows (Send + Inbound Receive)."""

from __future__ import annotations

from temporalio import workflow

from energy.use_cases.profile_read.workflow import (
    REQUIRED_DISPATCH_ACTIVITIES,
    REQUIRED_RESPONSE_ACTIVITIES,
    WORKFLOW_DAILY_LOAD_METER,
    WORKFLOW_DAILY_LOAD_METER_RESPONSE,
    ProcessProfileReadResponseOutcomeDto,
    ProfileReadBatchOutcomeDto,
    ProfileReadBatchWorkflowInput,
    ProfileReadResponseWorkflowInput,
    execute_profile_read_orchestration,
    execute_profile_response_workflow,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import workflow_tier


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=REQUIRED_DISPATCH_ACTIVITIES)
@workflow.defn(name=WORKFLOW_DAILY_LOAD_METER)
class DailyLoadMeterProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=REQUIRED_RESPONSE_ACTIVITIES)
@workflow.defn(name=WORKFLOW_DAILY_LOAD_METER_RESPONSE)
class DailyLoadMeterProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadResponseWorkflowInput
    ) -> ProcessProfileReadResponseOutcomeDto:
        return await execute_profile_response_workflow(payload)


__all__ = [
    "DailyLoadMeterProfileReadWorkflow",
    "DailyLoadMeterProfileResponseWorkflow",
]
