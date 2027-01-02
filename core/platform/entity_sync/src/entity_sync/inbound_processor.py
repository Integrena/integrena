"""Generic Step-1 Entity Inbound Sync Processor: per-app Hub write, GEM match, echo & conflict."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime

import structlog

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
from entity_sync._route_intent_builder import build_route_outbound_intent
from entity_sync.contracts import (
    EntityCrudInboundCommand,
    EntitySyncErrorCode,
    EntitySyncOutboundIntent,
    InboundSuppressionReason,
    InboundSyncOutcome,
    ParentEntityRef,
)
from entity_sync.ports import (
    EntitySyncEventPublisherPort,
    SyncableEntityAdapterPort,
    SyncableEntityRegistry,
)
from seedwork import DomainError, Result, ValidationError, generate_id, utc_now
from strace import TraceRecordLink, TraceRecordLinkRepositoryPort

logger = structlog.get_logger(__name__)


class EntityInboundSyncProcessor:
    """Reusable Step-1 engine: Hub upsert, GEM match, parent link, echo/conflict guard, fan-out."""

    def __init__(
        self,
        *,
        registry: SyncableEntityRegistry,
        gem_repo: GlobalEntityMapRepositoryPort,
        route_repo: EntitySyncRouteRepositoryPort,
        intent_publisher: EntitySyncEventPublisherPort,
        app_slug_by_connection_id: Mapping[str, str] | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._registry = registry
        self._gem = gem_repo
        self._routes = route_repo
        self._publisher = intent_publisher
        self._app_slugs = dict(app_slug_by_connection_id or {})
        self._trace_record_link_repo = trace_record_link_repo
        self._clock = clock

    async def _resolve_group_id(
        self,
        cmd: EntityCrudInboundCommand,
        adapter: SyncableEntityAdapterPort,
        existing_gem: GlobalEntityMapEntry | None,
    ) -> tuple[str, bool]:
        if existing_gem is not None:
            return existing_gem.group_id, True
        adapter_group = await adapter.find_group_id_by_natural_key(cmd.natural_key)
        if adapter_group:
            return adapter_group, True
        nk_matches = await self._gem.find_by_natural_key(
            entity_type=cmd.entity_type, natural_key=cmd.natural_key
        )
        if nk_matches:
            return nk_matches[0].group_id, True
        return generate_id(EntityMapIdPrefix.ENTITY_GROUP), False

    async def _resolve_parent_group_id(self, parent_ref: ParentEntityRef | None) -> str | None:
        if parent_ref is None:
            return None
        matches = await self._gem.find_by_natural_key(
            entity_type=parent_ref.entity_type, natural_key=parent_ref.natural_key
        )
        active = next((m for m in matches if m.lifecycle_state is GemLifecycleState.ACTIVE), None)
        return active.group_id if active is not None else None

    @staticmethod
    def _suppressed_outcome(
        *,
        group_id: str,
        entity_type: str,
        record_id: str | None,
        gem_entry_id: str,
        matched_existing: bool,
        reason: InboundSuppressionReason,
        suppressed_echo: bool = False,
    ) -> Result[InboundSyncOutcome, DomainError]:
        return Result.ok(
            InboundSyncOutcome(
                group_id=group_id,
                entity_type=entity_type,
                record_id=record_id,
                gem_entry_id=gem_entry_id,
                matched_existing=matched_existing,
                suppressed_echo=suppressed_echo,
                suppressed_reason=reason,
                dispatched_intents=(),
            )
        )

    @staticmethod
    def _collect_synced_fields(
        routes: Sequence[EntitySyncRoute], adapter: SyncableEntityAdapterPort
    ) -> tuple[str, ...]:
        fields = list(dict.fromkeys(f for r in routes for f in r.synced_fields))
        return tuple(fields) if fields else adapter.all_sync_fields

    async def process_inbound(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[InboundSyncOutcome, DomainError]:
        adapter = self._registry.get(cmd.entity_type)
        if adapter is None:
            return Result.fail(
                ValidationError(
                    code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                    message=f"Entity type '{cmd.entity_type}' is not registered for entity sync.",
                    remediation_hint="Register a SyncableEntityAdapterPort for this entity type.",
                )
            )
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
                entity_type=cmd.entity_type,
                record_id=existing_gem.canonical_row_id,
                gem_entry_id=existing_gem.id,
                matched_existing=True,
                reason=InboundSuppressionReason.TOMBSTONE_REJECTED,
            )

        group_id, matched_existing = await self._resolve_group_id(cmd, adapter, existing_gem)
        existing_record = await adapter.get_by_connection_external(
            connection_id=cmd.connection_id, external_id=cmd.external_id
        )
        projected_res = adapter.project_inbound_fields(cmd)
        if projected_res.is_err:
            return Result.fail(projected_res.unwrap_err())
        active_routes = await self._routes.list_routes_for_source(
            entity_type=cmd.entity_type, source_connection_id=cmd.connection_id
        )
        inbound_hash = compute_route_projected_hash(
            projected_res.unwrap(), self._collect_synced_fields(active_routes, adapter)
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
                entity_type=cmd.entity_type,
                record_id=existing_record.id if existing_record is not None else None,
                gem_entry_id=existing_gem.id,
                matched_existing=True,
                reason=InboundSuppressionReason.ECHO_LOOP_SUPPRESSED,
                suppressed_echo=True,
            )

        saved_res = await adapter.upsert_inbound(
            cmd,
            group_id=group_id,
            now_utc=now_utc,
            existing_id=existing_record.id if existing_record is not None else None,
        )
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        saved_record = saved_res.unwrap()
        canonical_fields = dict(saved_record.sync_fields)
        parent_ref = saved_record.parent_ref or adapter.extract_parent_ref(cmd.payload)
        parent_group_id = await self._resolve_parent_group_id(parent_ref)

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
            entity_type=cmd.entity_type,
            canonical_row_id=saved_record.id,
            connection_id=cmd.connection_id,
            external_system=cmd.app_slug,
            external_entity=cmd.external_entity,
            external_id=cmd.external_id,
            natural_key=cmd.natural_key,
            parent_group_id=parent_group_id,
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

        if self._trace_record_link_repo is not None and cmd.trace_id and cmd.trace_id.strip():
            entity_key = adapter.entity_type.strip().lower()
            link_res = await self._trace_record_link_repo.bulk_upsert(
                (
                    TraceRecordLink.create(
                        trace_id=cmd.trace_id,
                        entity_key=entity_key,
                        record_id=saved_record.id,
                        display_key=cmd.natural_key,
                        secondary_key=cmd.external_id,
                        summary=f"{cmd.app_slug} {cmd.operation.value}",
                        status=initial_sync_status.value,
                        created_at_utc=now_utc,
                    ),
                )
            )
            if link_res.is_err:
                logger.error(
                    "entity_sync_trace_record_links_upsert_failed",
                    trace_id=cmd.trace_id,
                    entity_key=entity_key,
                    record_id=saved_record.id,
                    error_code=link_res.unwrap_err().code,
                )

        if cmd.operation is GemOperation.DELETE:
            tomb_gem = await self._gem.tombstone_group(
                entity_type=cmd.entity_type,
                group_id=group_id,
                deleted_at_utc=now_utc,
                trace_id=cmd.trace_id,
            )
            if tomb_gem.is_err:
                return Result.fail(tomb_gem.unwrap_err())
            tomb_rec = await adapter.tombstone_by_group(group_id=group_id, now_utc=now_utc)
            if tomb_rec.is_err:
                return Result.fail(tomb_rec.unwrap_err())

        if cmd.initial_discovery_mode:
            return self._suppressed_outcome(
                group_id=group_id,
                entity_type=cmd.entity_type,
                record_id=saved_record.id,
                gem_entry_id=saved_gem.id,
                matched_existing=matched_existing,
                reason=InboundSuppressionReason.INITIAL_DISCOVERY_MODE,
            )
        if not active_routes:
            return self._suppressed_outcome(
                group_id=group_id,
                entity_type=cmd.entity_type,
                record_id=saved_record.id,
                gem_entry_id=saved_gem.id,
                matched_existing=matched_existing,
                reason=InboundSuppressionReason.NO_ACTIVE_ROUTES,
            )

        siblings = await self._gem.list_by_group(entity_type=cmd.entity_type, group_id=group_id)
        sibling_by_conn = {
            s.connection_id: s for s in siblings if s.connection_id != cmd.connection_id
        }
        group_records = await adapter.list_by_group(group_id)
        record_by_conn = {
            r.source_connection_id: r for r in group_records if r.source_connection_id is not None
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
                adapter=adapter,
                route=route,
                group_id=group_id,
                canonical_fields=canonical_fields,
                parent_ref=parent_ref,
                target_conn_id=target_conn_id,
                target_sibling=sibling_by_conn.get(target_conn_id),
                target_record=record_by_conn.get(target_conn_id),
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
                entity_type=cmd.entity_type,
                record_id=saved_record.id,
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


__all__ = ["EntityInboundSyncProcessor"]
