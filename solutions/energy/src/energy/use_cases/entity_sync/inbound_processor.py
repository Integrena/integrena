"""Step-1 Consumer Inbound Sync Processor: per-app Hub write, GEM match, echo & conflict guard."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime

from energy.domain.models import ConsumerRepositoryPort, EnergyEntity
from energy.use_cases.entity_sync._consumer_mapper import (
    ALL_CONSUMER_SYNC_FIELDS,
    build_inbound_consumer,
    build_route_outbound_intent,
)
from energy.use_cases.entity_sync.contracts import (
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    InboundSuppressionReason,
    InboundSyncOutcome,
)
from energy.use_cases.entity_sync.ports import EntitySyncEventPublisherPort
from entity_map import (
    EntityMapIdPrefix,
    EntitySyncRoute,
    EntitySyncRouteRepositoryPort,
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
    compute_route_projected_hash,
)
from seedwork import DomainError, Result, generate_id, utc_now

_CONSUMER_ENTITY_TYPE = EnergyEntity.CONSUMER.value


class ConsumerInboundSyncProcessor:
    """Reusable Step-1 engine: Hub upsert, GEM match, echo suppression, conflict check, fan-out."""

    def __init__(
        self,
        *,
        consumer_repo: ConsumerRepositoryPort,
        gem_repo: GlobalEntityMapRepositoryPort,
        route_repo: EntitySyncRouteRepositoryPort,
        intent_publisher: EntitySyncEventPublisherPort,
        app_slug_by_connection_id: Mapping[str, str] | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._consumers = consumer_repo
        self._gem = gem_repo
        self._routes = route_repo
        self._publisher = intent_publisher
        self._app_slugs = dict(app_slug_by_connection_id or {})
        self._clock = clock

    async def _resolve_group_id(
        self, cmd: EntityCrudInboundCommand, existing_gem: GlobalEntityMapEntry | None
    ) -> tuple[str, bool]:
        if existing_gem is not None:
            return existing_gem.group_id, True
        existing_consumer = await self._consumers.get_by_account_number(cmd.account_number)
        if existing_consumer is not None and existing_consumer.group_id:
            return existing_consumer.group_id, True
        nk_matches = await self._gem.find_by_natural_key(
            entity_type=_CONSUMER_ENTITY_TYPE, natural_key=cmd.account_number
        )
        if nk_matches:
            return nk_matches[0].group_id, True
        return generate_id(EntityMapIdPrefix.ENTITY_GROUP), False

    @staticmethod
    def _suppressed_outcome(
        *,
        group_id: str,
        consumer_id: str | None,
        gem_entry_id: str,
        matched_existing: bool,
        reason: InboundSuppressionReason,
        suppressed_echo: bool = False,
    ) -> Result[InboundSyncOutcome, DomainError]:
        return Result.ok(
            InboundSyncOutcome(
                group_id=group_id,
                consumer_id=consumer_id,
                gem_entry_id=gem_entry_id,
                matched_existing=matched_existing,
                suppressed_echo=suppressed_echo,
                suppressed_reason=reason,
                dispatched_intents=(),
            )
        )

    def _collect_synced_fields(self, routes: Sequence[EntitySyncRoute]) -> tuple[str, ...]:
        fields = list(dict.fromkeys(f for r in routes for f in r.synced_fields))
        return tuple(fields) if fields else ALL_CONSUMER_SYNC_FIELDS

    async def process_inbound(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[InboundSyncOutcome, DomainError]:
        now_utc = self._clock().astimezone(UTC)
        existing_gem = await self._gem.resolve_by_external(
            connection_id=cmd.connection_id,
            external_entity=cmd.external_entity,
            external_id=cmd.external_id,
        )
        if (
            existing_gem is not None
            and existing_gem.lifecycle_state is GemLifecycleState.DELETED
            and cmd.operation is not GemOperation.DELETE
        ):
            return self._suppressed_outcome(
                group_id=existing_gem.group_id,
                consumer_id=existing_gem.canonical_row_id,
                gem_entry_id=existing_gem.id,
                matched_existing=True,
                reason=InboundSuppressionReason.TOMBSTONE_REJECTED,
            )

        group_id, matched_existing = await self._resolve_group_id(cmd, existing_gem)
        existing_consumer = await self._consumers.get_by_connection_external(
            connection_id=cmd.connection_id, external_entity_id=cmd.external_id
        )
        consumer_res = build_inbound_consumer(
            cmd,
            group_id=group_id,
            now_utc=now_utc,
            existing_id=existing_consumer.id if existing_consumer is not None else None,
        )
        if consumer_res.is_err:
            return Result.fail(consumer_res.unwrap_err())
        consumer = consumer_res.unwrap()
        canonical_fields = consumer.to_sync_field_map()

        active_routes = await self._routes.list_routes_for_source(
            entity_type=_CONSUMER_ENTITY_TYPE, source_connection_id=cmd.connection_id
        )
        inbound_hash = compute_route_projected_hash(
            canonical_fields, self._collect_synced_fields(active_routes)
        )
        if (
            cmd.operation is not GemOperation.DELETE
            and existing_gem is not None
            and existing_gem.sync_status is GemSyncStatus.SYNCED
            and existing_gem.last_synced_hash is not None
            and existing_gem.last_synced_hash == inbound_hash
        ):
            return self._suppressed_outcome(
                group_id=group_id,
                consumer_id=existing_consumer.id if existing_consumer is not None else None,
                gem_entry_id=existing_gem.id,
                matched_existing=True,
                reason=InboundSuppressionReason.ECHO_LOOP_SUPPRESSED,
                suppressed_echo=True,
            )

        saved_consumer_res = await self._consumers.upsert(consumer)
        if saved_consumer_res.is_err:
            return Result.fail(saved_consumer_res.unwrap_err())
        saved_consumer = saved_consumer_res.unwrap()

        match_status = (
            GemMatchStatus.MATCHED
            if (matched_existing or cmd.is_primary)
            else GemMatchStatus.UNMATCHED
        )
        needs_fanout = not cmd.initial_discovery_mode and bool(active_routes)
        pending_status_by_op = {
            GemOperation.CREATE: GemSyncStatus.PENDING_CREATE,
            GemOperation.DELETE: GemSyncStatus.PENDING_DELETE,
        }
        initial_sync_status = (
            pending_status_by_op.get(cmd.operation, GemSyncStatus.PENDING_UPDATE)
            if needs_fanout
            else GemSyncStatus.SYNCED
        )
        gem_entry_res = GlobalEntityMapEntry.create(
            group_id=group_id,
            entity_type=_CONSUMER_ENTITY_TYPE,
            canonical_row_id=saved_consumer.id,
            connection_id=cmd.connection_id,
            external_system=cmd.app_slug,
            external_entity=cmd.external_entity,
            external_id=cmd.external_id,
            natural_key=cmd.account_number,
            is_origin=cmd.is_primary,
            lifecycle_state=(
                GemLifecycleState.DELETED
                if cmd.operation is GemOperation.DELETE
                else GemLifecycleState.ACTIVE
            ),
            match_status=match_status,
            sync_status=initial_sync_status,
            last_synced_hash=None if needs_fanout else inbound_hash,
            last_operation=cmd.operation,
            last_trace_id=cmd.trace_id,
            last_event_at_utc=cmd.source_updated_at_utc,
            last_synced_at_utc=None if needs_fanout else now_utc,
            now_utc=now_utc,
            entry_id=existing_gem.id if existing_gem is not None else None,
        )
        if gem_entry_res.is_err:
            return Result.fail(gem_entry_res.unwrap_err())
        gem_save_res = await self._gem.upsert(gem_entry_res.unwrap())
        if gem_save_res.is_err:
            return Result.fail(gem_save_res.unwrap_err())
        saved_gem = gem_save_res.unwrap()

        if cmd.operation is GemOperation.DELETE:
            tomb_gem = await self._gem.tombstone_group(
                entity_type=_CONSUMER_ENTITY_TYPE,
                group_id=group_id,
                deleted_at_utc=now_utc,
                trace_id=cmd.trace_id,
            )
            if tomb_gem.is_err:
                return Result.fail(tomb_gem.unwrap_err())
            tomb_cons = await self._consumers.tombstone_by_group(
                group_id=group_id, updated_at_utc=now_utc
            )
            if tomb_cons.is_err:
                return Result.fail(tomb_cons.unwrap_err())

        if cmd.initial_discovery_mode:
            return self._suppressed_outcome(
                group_id=group_id,
                consumer_id=saved_consumer.id,
                gem_entry_id=saved_gem.id,
                matched_existing=matched_existing,
                reason=InboundSuppressionReason.INITIAL_DISCOVERY_MODE,
            )
        if not active_routes:
            return self._suppressed_outcome(
                group_id=group_id,
                consumer_id=saved_consumer.id,
                gem_entry_id=saved_gem.id,
                matched_existing=matched_existing,
                reason=InboundSuppressionReason.NO_ACTIVE_ROUTES,
            )

        siblings = await self._gem.list_by_group(
            entity_type=_CONSUMER_ENTITY_TYPE, group_id=group_id
        )
        sibling_by_conn = {
            s.connection_id: s for s in siblings if s.connection_id != cmd.connection_id
        }
        group_consumers = await self._consumers.list_by_group(group_id)
        consumer_by_conn = {
            c.source_connection_id: c for c in group_consumers if c.source_connection_id is not None
        }
        intents: list[EntitySyncOutboundIntent] = []
        held_for_conflict = False
        for route in active_routes:
            if not route.allows_operation(cmd.operation):
                continue
            target_conn_id = route.resolve_target_for(cmd.connection_id)
            if target_conn_id is None:
                continue
            intent, flagged = build_route_outbound_intent(
                cmd=cmd,
                route=route,
                group_id=group_id,
                canonical_fields=canonical_fields,
                target_conn_id=target_conn_id,
                target_sibling=sibling_by_conn.get(target_conn_id),
                target_consumer=consumer_by_conn.get(target_conn_id),
                app_slug_by_connection_id=self._app_slugs,
            )
            if flagged:
                held_for_conflict = True
            if intent is not None:
                intents.append(intent)

        if intents:
            pub_res = await self._publisher.publish_intents(intents)
            if pub_res.is_err:
                return Result.fail(pub_res.unwrap_err())

        if cmd.operation is not GemOperation.DELETE:
            finalized_res = saved_gem.with_sync_state(
                synced_hash=inbound_hash,
                synced_at_utc=now_utc,
                operation=cmd.operation,
                trace_id=cmd.trace_id,
                event_at_utc=cmd.source_updated_at_utc,
            )
            if finalized_res.is_ok:
                finalize_save = await self._gem.upsert(finalized_res.unwrap())
                if finalize_save.is_err:
                    return Result.fail(finalize_save.unwrap_err())

        return Result.ok(
            InboundSyncOutcome(
                group_id=group_id,
                consumer_id=saved_consumer.id,
                gem_entry_id=saved_gem.id,
                matched_existing=matched_existing,
                suppressed_echo=False,
                suppressed_reason=(
                    InboundSuppressionReason.CONFLICT_HELD
                    if (not intents and held_for_conflict)
                    else None
                ),
                dispatched_intents=tuple(intents),
            )
        )


__all__ = ["ConsumerInboundSyncProcessor"]
