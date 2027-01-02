"""Step 2 (Receive from HES) deterministic Temporal workflow for Remote Disconnection."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from energy.use_cases.remote_disconnection.workflow import (
    ACTIVITY_PROCESS_DISCONNECT_RESPONSE,
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    ProcessDisconnectResponseInput,
    ProcessDisconnectResponseOutcomeDto,
    RemoteDisconnectResponseWorkflowInput,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier


def _response_retry_policy() -> RetryPolicy:
    return build_activity_retry_policy(
        initial_interval_seconds=2.0,
        maximum_interval_seconds=60.0,
        maximum_attempts=5,
    )


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_PROCESS_DISCONNECT_RESPONSE,),
)
@workflow.defn(name=WORKFLOW_REMOTE_DISCONNECT_RESPONSE)
class RemoteDisconnectResponseWorkflow:
    """Step 2 (Receive from HES): Correlates async HES response via WorkflowLink & notifies MDM."""

    @workflow.run
    async def run(
        self, payload: RemoteDisconnectResponseWorkflowInput
    ) -> ProcessDisconnectResponseOutcomeDto:
        info = workflow.info()
        result: ProcessDisconnectResponseOutcomeDto = await workflow.execute_activity(
            ACTIVITY_PROCESS_DISCONNECT_RESPONSE,
            ProcessDisconnectResponseInput(
                child_workflow_id=info.workflow_id,
                child_workflow_type=info.workflow_type,
                request=payload,
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=_response_retry_policy(),
            result_type=ProcessDisconnectResponseOutcomeDto,
        )
        return result


__all__ = ["RemoteDisconnectResponseWorkflow"]
