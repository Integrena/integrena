"""Flow-1 Temporal cursor-loop workflow & activity for Consumer Initial Full Push to a new app."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy

from temporal.contracts import WorkflowTaskQueue
from temporal.registry import activity_tier, workflow_tier

with workflow.unsafe.imports_passed_through():
    from energy.domain.models import ConsumerRepositoryPort, EnergyEntity
    from energy.use_cases.entity_sync.contracts import (
        INITIAL_PUSH_MAX_PAGES_PER_RUN,
        WORKFLOW_CONSUMER_INITIAL_PUSH,
        EntitySyncOutboundIntent,
        InitialPushPageResult,
        InitialPushWorkflowInput,
        InitialPushWorkflowResult,
    )
    from energy.use_cases.entity_sync.outbound_processor import ConsumerOutboundSyncProcessor
    from entity_map import (
        EntitySyncRouteRepositoryPort,
        GemOperation,
        GemSyncStatus,
        GlobalEntityMapRepositoryPort,
        compute_route_projected_hash,
    )
    from seedwork import utc_now

_ACTIVITY_PUSH_PAGE = "energy.entity_sync.push_consumer_page"
_CONSUMER_ENTITY_TYPE = EnergyEntity.CONSUMER.value


class ConsumerInitialPushActivities:
    """Stateless Temporal activity batching primary Consumers to seed a newly onboarded app."""

    def __init__(
        self,
        *,
        consumer_repo: ConsumerRepositoryPort,
        gem_repo: GlobalEntityMapRepositoryPort,
        route_repo: EntitySyncRouteRepositoryPort,
        outbound_processor: ConsumerOutboundSyncProcessor,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._consumers = consumer_repo
        self._gem = gem_repo
        self._routes = route_repo
        self._outbound = outbound_processor
        self._clock = clock

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=_ACTIVITY_PUSH_PAGE)
    async def push_consumer_page(self, req: InitialPushWorkflowInput) -> InitialPushPageResult:
        now_utc = self._clock().astimezone(UTC)
        route = await self._routes.get_by_id(req.route_id)
        synced_fields = route.synced_fields if route is not None else ()
        page = await self._consumers.list_primary_page(
            after_id=req.after_consumer_id,
            limit=req.batch_size,
        )
        if not page:
            return InitialPushPageResult(
                dispatched_count=0,
                failed_count=0,
                next_cursor_id=None,
                has_more=False,
            )

        group_ids = [consumer.group_id or consumer.id for consumer in page]
        existing_by_group = await self._gem.list_by_groups_for_connection(
            entity_type=_CONSUMER_ENTITY_TYPE,
            group_ids=group_ids,
            connection_id=req.target_connection_id,
        )
        intents: list[EntitySyncOutboundIntent] = []
        for consumer in page:
            group_id = consumer.group_id or consumer.id
            existing_rows = existing_by_group.get(group_id, ())
            existing_target = existing_rows[0] if existing_rows else None
            fields = consumer.to_sync_field_map()
            proj_hash = compute_route_projected_hash(fields, synced_fields)
            if (
                existing_target is not None
                and existing_target.sync_status is GemSyncStatus.SYNCED
                and existing_target.last_synced_hash == proj_hash
            ):
                continue
            intents.append(
                EntitySyncOutboundIntent.create(
                    route_id=req.route_id,
                    group_id=group_id,
                    entity_type=_CONSUMER_ENTITY_TYPE,
                    operation=(
                        GemOperation.UPDATE if existing_target is not None else GemOperation.CREATE
                    ),
                    source_connection_id=consumer.source_connection_id or "hub",
                    target_connection_id=req.target_connection_id,
                    target_app_slug=req.target_app_slug,
                    target_external_entity=req.target_external_entity,
                    target_external_id=existing_target.external_id if existing_target else None,
                    canonical_fields=fields,
                    projected_hash=proj_hash,
                    origin_trace_id=req.origin_trace_id,
                    source_updated_at_utc=consumer.updated_at_utc or now_utc,
                )
            )

        outcomes = await self._outbound.dispatch_batch(intents)
        dispatched = sum(1 for o in outcomes if o.status is GemSyncStatus.SYNCED)
        failed = sum(1 for o in outcomes if o.status is GemSyncStatus.FAILED)
        last_id = page[-1].id
        has_more = len(page) >= req.batch_size
        return InitialPushPageResult(
            dispatched_count=dispatched,
            failed_count=failed,
            next_cursor_id=last_id if has_more else None,
            has_more=has_more,
        )


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(_ACTIVITY_PUSH_PAGE,),
)
@workflow.defn(name=WORKFLOW_CONSUMER_INITIAL_PUSH)
class ConsumerInitialPushWorkflow:
    """Bounded cursor-loop workflow (continue_as_new) pushing Hub Consumers to a new app."""

    @workflow.run
    async def run(self, req: InitialPushWorkflowInput) -> InitialPushWorkflowResult:
        cursor = req.after_consumer_id
        total_dispatched = req.total_dispatched_so_far
        total_failed = req.total_failed_so_far
        pages_processed = 0

        while True:
            page_req = InitialPushWorkflowInput(
                route_id=req.route_id,
                target_connection_id=req.target_connection_id,
                target_app_slug=req.target_app_slug,
                target_external_entity=req.target_external_entity,
                origin_trace_id=req.origin_trace_id,
                after_consumer_id=cursor,
                batch_size=req.batch_size,
                total_dispatched_so_far=total_dispatched,
                total_failed_so_far=total_failed,
            )
            page_res = await workflow.execute_activity(
                _ACTIVITY_PUSH_PAGE,
                page_req,
                result_type=InitialPushPageResult,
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
                return InitialPushWorkflowResult(
                    route_id=req.route_id,
                    target_connection_id=req.target_connection_id,
                    total_dispatched=total_dispatched,
                    total_failed=total_failed,
                )
            if pages_processed >= INITIAL_PUSH_MAX_PAGES_PER_RUN:
                workflow.continue_as_new(
                    InitialPushWorkflowInput(
                        route_id=req.route_id,
                        target_connection_id=req.target_connection_id,
                        target_app_slug=req.target_app_slug,
                        target_external_entity=req.target_external_entity,
                        origin_trace_id=req.origin_trace_id,
                        after_consumer_id=cursor,
                        batch_size=req.batch_size,
                        total_dispatched_so_far=total_dispatched,
                        total_failed_so_far=total_failed,
                    )
                )


__all__ = [
    "ConsumerInitialPushActivities",
    "ConsumerInitialPushWorkflow",
]
