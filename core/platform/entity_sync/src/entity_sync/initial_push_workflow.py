"""Pure deterministic Temporal cursor-loop workflow for Entity Initial Full Push."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from entity_sync._enums import (
    ACTIVITY_ENTITY_INITIAL_PUSH_PAGE,
    INITIAL_PUSH_MAX_PAGES_PER_RUN,
    WORKFLOW_ENTITY_INITIAL_PUSH,
)
from entity_sync.contracts import (
    EntityInitialPushInput,
    EntityInitialPushPageResult,
    EntityInitialPushResult,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import workflow_tier


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_ENTITY_INITIAL_PUSH_PAGE,),
)
@workflow.defn(name=WORKFLOW_ENTITY_INITIAL_PUSH)
class EntityInitialPushWorkflow:
    """Single generic bounded cursor-loop workflow pushing any registered Hub entity to a new app."""

    @workflow.run
    async def run(self, req: EntityInitialPushInput) -> EntityInitialPushResult:
        cursor = req.after_record_id
        total_dispatched = req.total_dispatched_so_far
        total_failed = req.total_failed_so_far
        pages_processed = 0

        while True:
            page_req = EntityInitialPushInput(
                entity_type=req.entity_type,
                route_id=req.route_id,
                target_connection_id=req.target_connection_id,
                target_app_slug=req.target_app_slug,
                target_external_entity=req.target_external_entity,
                origin_trace_id=req.origin_trace_id,
                after_record_id=cursor,
                batch_size=req.batch_size,
                total_dispatched_so_far=total_dispatched,
                total_failed_so_far=total_failed,
            )
            page_res = await workflow.execute_activity(
                ACTIVITY_ENTITY_INITIAL_PUSH_PAGE,
                page_req,
                result_type=EntityInitialPushPageResult,
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=2),
                    maximum_attempts=3,
                ),
            )
            total_dispatched += page_res.dispatched_count
            total_failed += page_res.failed_count
            cursor = page_res.next_cursor_id
            pages_processed += 1

            if not page_res.has_more or cursor is None:
                return EntityInitialPushResult(
                    entity_type=req.entity_type,
                    route_id=req.route_id,
                    target_connection_id=req.target_connection_id,
                    total_dispatched=total_dispatched,
                    total_failed=total_failed,
                )
            if pages_processed >= INITIAL_PUSH_MAX_PAGES_PER_RUN:
                workflow.continue_as_new(
                    EntityInitialPushInput(
                        entity_type=req.entity_type,
                        route_id=req.route_id,
                        target_connection_id=req.target_connection_id,
                        target_app_slug=req.target_app_slug,
                        target_external_entity=req.target_external_entity,
                        origin_trace_id=req.origin_trace_id,
                        after_record_id=cursor,
                        batch_size=req.batch_size,
                        total_dispatched_so_far=total_dispatched,
                        total_failed_so_far=total_failed,
                    )
                )


__all__ = ["EntityInitialPushWorkflow"]
