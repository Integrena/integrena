"""Instantaneous Profile Read (HESDB) Temporal workflows (Send + Inbound Receive)."""

from __future__ import annotations

from temporalio import workflow

from energy.use_cases.profile_read.workflow import (
    REQUIRED_DISPATCH_ACTIVITIES,
    REQUIRED_RESPONSE_ACTIVITIES,
    WORKFLOW_INSTANTANEOUS_HESDB,
    WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE,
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
@workflow.defn(name=WORKFLOW_INSTANTANEOUS_HESDB)
class InstantaneousHesdbProfileReadWorkflow:
    @workflow.run
    async def run(self, payload: ProfileReadBatchWorkflowInput) -> ProfileReadBatchOutcomeDto:
        return await execute_profile_read_orchestration(payload)


@workflow_tier(WorkflowTaskQueue.DEFAULT, required_activities=REQUIRED_RESPONSE_ACTIVITIES)
@workflow.defn(name=WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE)
class InstantaneousHesdbProfileResponseWorkflow:
    @workflow.run
    async def run(
        self, payload: ProfileReadResponseWorkflowInput
    ) -> ProcessProfileReadResponseOutcomeDto:
        return await execute_profile_response_workflow(payload)


__all__ = [
    "InstantaneousHesdbProfileReadWorkflow",
    "InstantaneousHesdbProfileResponseWorkflow",
]
