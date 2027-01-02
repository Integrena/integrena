"""Deterministic platform Temporal workflow for Connection Entity Sync (manual & scheduled)."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from entity_sync._enums import (
    ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC,
    WORKFLOW_CONNECTION_ENTITY_SYNC,
)
from entity_sync.connection_sync.contracts import (
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from temporal.contracts import EGRESS_TASK_QUEUE_PREFIX, WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_SYNC_RETRY_POLICY = build_activity_retry_policy(
    maximum_attempts=10,
    maximum_interval_seconds=300.0,
    non_retryable_error_types=(
        "VALIDATION_ERROR",
        "UNSUPPORTED_ENTITY",
        "INVALID_CONNECTION",
        "NOT_FOUND",
    ),
)


def _resolve_sync_task_queue(cmd: ConnectionEntitySyncInput) -> str:
    """Route sync activity to rate-limited ``egress.<slug>`` when configured, else ``default``."""
    raw = cmd.egress_task_queue.strip() if cmd.egress_task_queue else ""
    if raw.startswith(EGRESS_TASK_QUEUE_PREFIX) and len(raw) > len(EGRESS_TASK_QUEUE_PREFIX):
        return raw
    return WorkflowTaskQueue.DEFAULT.value


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC,),
)
@workflow.defn(name=WORKFLOW_CONNECTION_ENTITY_SYNC)
class ConnectionEntitySyncWorkflow:
    """Resumable cursor-loop workflow supporting infinite-scale backfills via continue_as_new."""

    async def _execute_chunk(
        self, chunk_input: ConnectionEntitySyncInput, *, task_queue: str
    ) -> ConnectionEntitySyncOutcomeDto:
        outcome: ConnectionEntitySyncOutcomeDto = await workflow.execute_activity(
            ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC,
            chunk_input,
            task_queue=task_queue,
            start_to_close_timeout=timedelta(minutes=10),
            schedule_to_close_timeout=timedelta(minutes=30),
            heartbeat_timeout=timedelta(minutes=2),
            retry_policy=_SYNC_RETRY_POLICY,
            result_type=ConnectionEntitySyncOutcomeDto,
        )
        return outcome

    @workflow.run
    async def run(self, cmd: ConnectionEntitySyncInput) -> ConnectionEntitySyncOutcomeDto:
        target_queue = _resolve_sync_task_queue(cmd)
        current = cmd
        local_chunks = 0
        while True:
            outcome = await self._execute_chunk(current, task_queue=target_queue)
            if not outcome.has_more:
                return outcome

            local_chunks += 1
            next_input = ConnectionEntitySyncInput(
                connection_id=current.connection_id,
                connection_entity_id=current.connection_entity_id,
                trigger_type=current.trigger_type,
                correlation_id=current.correlation_id,
                sync_run_id=outcome.sync_run_id,
                sync_strategy=current.sync_strategy,
                trace_id=outcome.trace_id or current.trace_id,
                cursor=outcome.next_cursor,
                prior_records_fetched=outcome.records_fetched,
                prior_records_synced=outcome.records_synced,
                prior_records_failed=outcome.records_failed,
                prior_first_error=outcome.error_detail or current.prior_first_error,
                chunks_executed=current.chunks_executed + 1,
                is_continuation=True,
                egress_task_queue=current.egress_task_queue,
                max_chunks_per_generation=current.max_chunks_per_generation,
            )
            if (
                workflow.info().is_continue_as_new_suggested()
                or local_chunks >= current.max_chunks_per_generation
            ):
                workflow.continue_as_new(next_input)
            current = next_input


__all__ = ["ConnectionEntitySyncWorkflow"]
