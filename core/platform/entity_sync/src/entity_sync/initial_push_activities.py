"""Stateless Temporal activity batching primary Hub entities for Entity Initial Full Push."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from temporalio import activity

from entity_map import (
    EntitySyncRouteRepositoryPort,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapRepositoryPort,
    compute_route_projected_hash,
)
from entity_sync._enums import ACTIVITY_ENTITY_INITIAL_PUSH_PAGE, HUB_SOURCE_CONNECTION_ID
from entity_sync.contracts import (
    EntityInitialPushInput,
    EntityInitialPushPageResult,
    EntitySyncOutboundIntent,
)
from entity_sync.outbound_processor import EntityOutboundSyncProcessor
from entity_sync.ports import SyncableEntityRegistry
from seedwork import utc_now
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import activity_tier


class EntityInitialPushActivities:
    """Stateless Temporal activity batching primary Hub entities to seed a newly onboarded app."""

    def __init__(
        self,
        *,
        registry: SyncableEntityRegistry,
        gem_repo: GlobalEntityMapRepositoryPort,
        route_repo: EntitySyncRouteRepositoryPort,
        outbound_processor: EntityOutboundSyncProcessor,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._registry = registry
        self._gem = gem_repo
        self._routes = route_repo
        self._outbound = outbound_processor
        self._clock = clock

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_ENTITY_INITIAL_PUSH_PAGE)
    async def push_entity_page(self, req: EntityInitialPushInput) -> EntityInitialPushPageResult:
        clean_type = req.entity_type.strip().upper()
        adapter = self._registry.get(clean_type)
        if adapter is None:
            raise ValueError(
                f"Entity type '{clean_type}' is not registered in SyncableEntityRegistry."
            )
        now_utc = self._clock().astimezone(UTC)
        route = await self._routes.get_by_id(req.route_id)
        synced_fields = route.synced_fields if route is not None else ()
        page = await adapter.list_page_after(after_id=req.after_record_id, limit=req.batch_size)
        if not page:
            return EntityInitialPushPageResult(
                dispatched_count=0,
                failed_count=0,
                next_cursor_id=None,
                has_more=False,
            )

        group_ids = [record.group_id or record.id for record in page]
        existing_by_group = await self._gem.list_by_groups_for_connection(
            entity_type=clean_type,
            group_ids=group_ids,
            connection_id=req.target_connection_id,
        )
        intents: list[EntitySyncOutboundIntent] = []
        for record in page:
            group_id = record.group_id or record.id
            existing_rows = existing_by_group.get(group_id, ())
            existing_target = existing_rows[0] if existing_rows else None
            fields = dict(record.sync_fields)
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
                    entity_type=clean_type,
                    natural_key=record.natural_key,
                    operation=(
                        GemOperation.UPDATE if existing_target is not None else GemOperation.CREATE
                    ),
                    source_connection_id=record.source_connection_id or HUB_SOURCE_CONNECTION_ID,
                    target_connection_id=req.target_connection_id,
                    target_app_slug=req.target_app_slug,
                    target_external_entity=req.target_external_entity,
                    target_external_id=existing_target.external_id if existing_target else None,
                    canonical_fields=fields,
                    projected_hash=proj_hash,
                    origin_trace_id=req.origin_trace_id,
                    source_updated_at_utc=record.updated_at_utc or now_utc,
                    parent_ref=record.parent_ref,
                )
            )

        outcomes = await self._outbound.dispatch_batch(intents)
        dispatched = sum(1 for o in outcomes if o.status is GemSyncStatus.SYNCED)
        failed = sum(1 for o in outcomes if o.status is GemSyncStatus.FAILED)
        last_id = page[-1].id
        has_more = len(page) >= req.batch_size
        return EntityInitialPushPageResult(
            dispatched_count=dispatched,
            failed_count=failed,
            next_cursor_id=last_id if has_more else None,
            has_more=has_more,
        )


__all__ = ["EntityInitialPushActivities"]
