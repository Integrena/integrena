"""Built-in Layer-1 worker runtime wiring for platform Hub-and-Spoke Entity Sync."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace

from connections import ConnectionSpec, EntityRecordIngestorRegistry, GenericRestDiscoveryConnector
from entity_map import DatabaseProviderEntitySyncRouteRepository, EntitySyncRouteRepositoryPort
from entity_sync import (
    ENTITY_SYNC_INBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_INBOUND_TOPIC,
    ENTITY_SYNC_INBOUND_TRIGGER_NAME,
    ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_OUTBOUND_TOPIC,
    ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
    ConnectionEntitySyncActivities,
    EntityInboundSyncProcessor,
    EntityInitialPushActivities,
    EntityOutboundSyncProcessor,
    EntitySyncInboundStreamHandler,
    EntitySyncOutboundStreamHandler,
    HttpEntityOutboundAdapter,
    KafkaEntitySyncIntentPublisher,
)
from pubsub import BatchMessageHandler
from runtime import CallableRef, ModuleManifest, StreamTriggerSpec
from runtime.worker import RuntimeContext, compose_entity_ingestors, compose_syncable_entities
from seedwork import DomainError, Result
from temporal import StreamDispatchMode

_DEFAULT_ENTITY_SYNC_BATCH_SIZE = 250
_DEFAULT_ENTITY_SYNC_WAIT_MS = 250


def _resolve_route_repo(ctx: RuntimeContext) -> EntitySyncRouteRepositoryPort:
    return (
        ctx.sync_route_repo
        if ctx.sync_route_repo is not None
        else DatabaseProviderEntitySyncRouteRepository(ctx.db_provider)
    )


def _build_outbound_processor(ctx: RuntimeContext) -> EntityOutboundSyncProcessor:
    async def _resolve_headers(
        conn: ConnectionSpec,
    ) -> Result[Mapping[str, str], DomainError]:
        auth_res = await ctx.resolve_http_auth(conn)
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        return Result.ok(auth_res.unwrap().headers)

    return EntityOutboundSyncProcessor(
        registry=ctx.syncable_entities,
        gem_repo=ctx.gem_repo,
        connection_repo=ctx.connection_repo,
        delivery_executor=ctx.delivery_executor,
        http_adapter=HttpEntityOutboundAdapter(http_client=ctx.http_client),
        auth_headers_resolver=_resolve_headers,
        clock=ctx.clock,
    )


def build_platform_entity_sync_triggers(
    *, app_slug: str | None = None
) -> tuple[StreamTriggerSpec, StreamTriggerSpec]:
    """Return the canonical Step-1 inbound & Step-2 outbound DIRECT_INGEST triggers."""
    clean_app = (app_slug or "").strip().lower()
    suffix = f"-{clean_app}" if clean_app and clean_app != "platform" else ""
    inbound_trigger = StreamTriggerSpec(
        trigger_name=ENTITY_SYNC_INBOUND_TRIGGER_NAME,
        topic=ENTITY_SYNC_INBOUND_TOPIC,
        consumer_group=f"{ENTITY_SYNC_INBOUND_CONSUMER_GROUP}{suffix}",
        dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
        direct_handler_factory=CallableRef(
            "worker.entity_sync_runtime",
            "build_platform_entity_sync_inbound_handler",
        ),
        max_batch_size=_DEFAULT_ENTITY_SYNC_BATCH_SIZE,
        max_batch_wait_ms=_DEFAULT_ENTITY_SYNC_WAIT_MS,
    )
    outbound_trigger = StreamTriggerSpec(
        trigger_name=ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
        topic=ENTITY_SYNC_OUTBOUND_TOPIC,
        consumer_group=f"{ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP}{suffix}",
        dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
        direct_handler_factory=CallableRef(
            "worker.entity_sync_runtime",
            "build_platform_entity_sync_outbound_handler",
        ),
        max_batch_size=_DEFAULT_ENTITY_SYNC_BATCH_SIZE,
        max_batch_wait_ms=_DEFAULT_ENTITY_SYNC_WAIT_MS,
    )
    return inbound_trigger, outbound_trigger


def build_platform_entity_sync_inbound_handler(ctx: RuntimeContext) -> BatchMessageHandler:
    """Assemble Flow-4 DIRECT_INGEST Step-1 inbound handler across all registered entities."""
    processor = EntityInboundSyncProcessor(
        registry=ctx.syncable_entities,
        gem_repo=ctx.gem_repo,
        route_repo=_resolve_route_repo(ctx),
        intent_publisher=KafkaEntitySyncIntentPublisher(publisher=ctx.message_publisher),
        trace_record_link_repo=ctx.trace_record_link_repo,
        clock=ctx.clock,
    )
    return EntitySyncInboundStreamHandler(
        inbound_processor=processor,
        raw_event_repo=ctx.raw_event_repo,
        clock=ctx.clock,
    ).handle_batch


def build_platform_entity_sync_outbound_handler(ctx: RuntimeContext) -> BatchMessageHandler:
    """Assemble Flow-4 DIRECT_INGEST Step-2 outbound handler across all registered entities."""
    return EntitySyncOutboundStreamHandler(
        outbound_processor=_build_outbound_processor(ctx)
    ).handle_batch


def build_platform_entity_sync_activities(ctx: RuntimeContext) -> EntityInitialPushActivities:
    """Assemble EntityInitialPushActivities for platform.EntityInitialPushWorkflow."""
    return EntityInitialPushActivities(
        registry=ctx.syncable_entities,
        gem_repo=ctx.gem_repo,
        route_repo=_resolve_route_repo(ctx),
        outbound_processor=_build_outbound_processor(ctx),
        clock=ctx.clock,
    )


def build_platform_connection_sync_activities(
    ctx: RuntimeContext,
) -> ConnectionEntitySyncActivities:
    """Assemble ConnectionEntitySyncActivities for platform.ConnectionEntitySyncWorkflow."""
    return ConnectionEntitySyncActivities(
        connection_repo=ctx.connection_repo,
        sync_run_repo=ctx.sync_run_repo,
        discovery_connector=GenericRestDiscoveryConnector(ctx.http_client),
        ingestor_registry=ctx.entity_ingestors or EntityRecordIngestorRegistry(),
        raw_event_repo=ctx.raw_event_repo,
        object_storage=ctx.object_storage,
        secret_provider=ctx.secret_provider,
        oauth2_token_manager=ctx.oauth2_token_manager,
        mtls_configured=ctx.mtls_configured,
        trace_repo=ctx.trace_repo,
        trace_record_link_repo=ctx.trace_record_link_repo,
    )


def wire_platform_sync_runtime(
    manifests: Sequence[ModuleManifest], ctx: RuntimeContext
) -> tuple[
    RuntimeContext, ConnectionEntitySyncActivities | None, EntityInitialPushActivities | None
]:
    """Compose module entity ingestors/adapters onto RuntimeContext and build sync activities."""
    entity_ingestors = compose_entity_ingestors(manifests, ctx)
    syncable_entities = compose_syncable_entities(manifests, ctx.db_provider)
    updated_ctx = replace(
        ctx, entity_ingestors=entity_ingestors, syncable_entities=syncable_entities
    )
    connection_sync = (
        build_platform_connection_sync_activities(updated_ctx)
        if entity_ingestors.registered_entity_types()
        else None
    )
    entity_sync = build_platform_entity_sync_activities(updated_ctx) if syncable_entities else None
    return updated_ctx, connection_sync, entity_sync


__all__ = [
    "build_platform_connection_sync_activities",
    "build_platform_entity_sync_activities",
    "build_platform_entity_sync_inbound_handler",
    "build_platform_entity_sync_outbound_handler",
    "build_platform_entity_sync_triggers",
    "wire_platform_sync_runtime",
]
