"""Platform-owned Temporal workflow driving CorrelationExpirySweeper across all enabled modules."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from correlation.expiry_contracts import (
    ACTIVITY_SWEEP_EXPIRED_CORRELATIONS,
    WORKFLOW_CORRELATION_EXPIRY_SWEEP,
    CorrelationExpirySweepInput,
    CorrelationExpirySweepOutcome,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import workflow_tier

_DEFAULT_SWEEP_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
)


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_SWEEP_EXPIRED_CORRELATIONS,),
)
@workflow.defn(name=WORKFLOW_CORRELATION_EXPIRY_SWEEP)
class CorrelationExpirySweepWorkflow:
    """Periodic platform sweep expiring overdue WAITING WorkflowLinks for registered modules."""

    @workflow.run
    async def run(
        self, payload: CorrelationExpirySweepInput | None = None
    ) -> CorrelationExpirySweepOutcome:
        req = payload if payload is not None else CorrelationExpirySweepInput()
        result: CorrelationExpirySweepOutcome = await workflow.execute_activity(
            ACTIVITY_SWEEP_EXPIRED_CORRELATIONS,
            req,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=_DEFAULT_SWEEP_RETRY,
            result_type=CorrelationExpirySweepOutcome,
        )
        return result


__all__ = ["CorrelationExpirySweepWorkflow"]
