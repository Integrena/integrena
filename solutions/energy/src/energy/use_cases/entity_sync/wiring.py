"""Declarative wiring for Entity Sync activities, Step-1 inbound & Step-2 outbound streams."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime

import structlog

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from connections import ConnectionSpec, JsonBatchMessage, JsonMessagePublisherPort
from energy.data.repositories import DatabaseProviderConsumerRepository
from energy.use_cases.entity_sync._inbound_audit import (
    DEFAULT_INBOUND_SOURCE,
    build_inbound_raw_audit,
    build_malformed_json_audit,
    build_non_object_audit,
)
from energy.use_cases.entity_sync.contracts import (
    ENTITY_SYNC_OUTBOUND_TOPIC,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
)
from energy.use_cases.entity_sync.inbound_processor import ConsumerInboundSyncProcessor
from energy.use_cases.entity_sync.initial_push_workflow import ConsumerInitialPushActivities
from energy.use_cases.entity_sync.outbound_adapters import build_consumer_outbound_adapters
from energy.use_cases.entity_sync.outbound_processor import ConsumerOutboundSyncProcessor
from energy.use_cases.entity_sync.ports import EntitySyncEventPublisherPort
from entity_map import DatabaseProviderEntitySyncRouteRepository, EntitySyncRouteRepositoryPort
from pubsub.domain import BatchDisposition, ConsumerVerdict, ReceivedMessage
from pubsub.ports import BatchMessageHandler
from runtime.worker import RuntimeContext
from seedwork import DomainError, ErrorCategory, JsonDict, Result, utc_now

logger = structlog.get_logger(__name__)
_HEADER_ORIGIN_TRACE_ID = "x-integrena-origin-trace-id"
_HEADER_ROUTE_ID = "x-integrena-route-id"
_HEADER_TARGET_CONNECTION_ID = "x-integrena-target-connection-id"
_OUTBOUND_EVENT_TYPE = "energy.entity_sync.outbound"


class KafkaEntitySyncIntentPublisher(EntitySyncEventPublisherPort):
    """Publishes Step-1 EntitySyncOutboundIntent events to integrena.entity_sync.outbound."""

    def __init__(
        self,
        *,
        publisher: JsonMessagePublisherPort,
        topic: str = ENTITY_SYNC_OUTBOUND_TOPIC,
    ) -> None:
        self._publisher = publisher
        self._topic = topic

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]:
        if not intents:
            return Result.ok(0)
        batch = [
            JsonBatchMessage(
                topic=self._topic,
                key=intent.group_id,
                payload_bytes=json.dumps(intent.to_json_dict(), sort_keys=True, default=str).encode(
                    "utf-8"
                ),
                correlation_id=intent.origin_trace_id,
                headers={
                    _HEADER_ORIGIN_TRACE_ID: intent.origin_trace_id,
                    _HEADER_ROUTE_ID: intent.route_id,
                    _HEADER_TARGET_CONNECTION_ID: intent.target_connection_id,
                },
                event_type=_OUTBOUND_EVENT_TYPE,
            )
            for intent in intents
        ]
        res = await self._publisher.publish_json_batch(messages=batch)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(len(intents))


class EntitySyncInboundStreamHandler:
    """Flow-4 DIRECT_INGEST Kafka handler consuming integrena.entity_sync.inbound."""

    def __init__(
        self,
        *,
        inbound_processor: ConsumerInboundSyncProcessor,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._inbound = inbound_processor
        self._raw_events = raw_event_repo
        self._clock = clock

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if not messages:
            return BatchDisposition.ack_all()
        now_utc = self._clock().astimezone(UTC)
        overrides: dict[str, ConsumerVerdict] = {}
        audits: list[RawEventAudit] = []
        for msg in messages:
            audit_rec = await self._process_message(msg, now_utc, overrides)
            if audit_rec is not None:
                audits.append(audit_rec)

        if audits and self._raw_events is not None:
            save_res = await self._raw_events.save_batch(audits)
            if save_res.is_err:
                logger.error(
                    "entity_sync_inbound_raw_audit_save_failed",
                    error_code=save_res.unwrap_err().code,
                )
                return BatchDisposition.nack_all()

        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK, overrides=overrides
        )

    async def _process_message(
        self,
        msg: ReceivedMessage,
        now_utc: datetime,
        overrides: dict[str, ConsumerVerdict],
    ) -> RawEventAudit | None:
        try:
            decoded: object = json.loads(msg.payload_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            overrides[msg.ack_token] = ConsumerVerdict.REJECT
            return build_malformed_json_audit(msg, now_utc)
        if not isinstance(decoded, dict):
            overrides[msg.ack_token] = ConsumerVerdict.REJECT
            return build_non_object_audit(msg, now_utc)

        payload_dict: JsonDict = {str(k): v for k, v in decoded.items()}
        src_hint = str(payload_dict.get("app_slug") or DEFAULT_INBOUND_SOURCE).strip()
        raw_trace = payload_dict.get("trace_id")
        trace_hint = raw_trace.strip() if isinstance(raw_trace, str) and raw_trace.strip() else None
        cmd_res = EntityCrudInboundCommand.from_json_dict(payload_dict)
        if cmd_res.is_err:
            err = cmd_res.unwrap_err()
            overrides[msg.ack_token] = ConsumerVerdict.REJECT
            return build_inbound_raw_audit(
                msg=msg,
                now_utc=now_utc,
                source_system=src_hint,
                status=RawEventStatus.QUARANTINED,
                payload_json=payload_dict,
                trace_id=trace_hint,
                quarantine_code=err.code,
                remediation_hint=f"Consumer update from {src_hint} was rejected: {err.message}",
            )

        cmd = cmd_res.unwrap()
        proc_res = await self._inbound.process_inbound(cmd)
        if proc_res.is_err:
            err = proc_res.unwrap_err()
            if err.category in (ErrorCategory.TRANSIENT, ErrorCategory.UPSTREAM_FAILURE):
                overrides[msg.ack_token] = ConsumerVerdict.NACK
                return None
            overrides[msg.ack_token] = ConsumerVerdict.REJECT
            return build_inbound_raw_audit(
                msg=msg,
                now_utc=now_utc,
                source_system=cmd.app_slug,
                status=RawEventStatus.QUARANTINED,
                payload_json=payload_dict,
                trace_id=cmd.trace_id,
                correlation_id=cmd.account_number,
                quarantine_code=err.code,
                remediation_hint=err.message,
            )

        return build_inbound_raw_audit(
            msg=msg,
            now_utc=now_utc,
            source_system=cmd.app_slug,
            status=RawEventStatus.NORMALIZED,
            payload_json=payload_dict,
            trace_id=cmd.trace_id,
            correlation_id=cmd.account_number,
        )


class EntitySyncOutboundStreamHandler:
    """Flow-4 DIRECT_INGEST Kafka handler consuming integrena.entity_sync.outbound."""

    def __init__(self, *, outbound_processor: ConsumerOutboundSyncProcessor) -> None:
        self._outbound = outbound_processor

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if not messages:
            return BatchDisposition.ack_all()
        valid_pairs: list[tuple[str, EntitySyncOutboundIntent]] = []
        overrides: dict[str, ConsumerVerdict] = {}
        for msg in messages:
            try:
                decoded: object = json.loads(msg.payload_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                overrides[msg.ack_token] = ConsumerVerdict.REJECT
                continue
            if not isinstance(decoded, dict):
                overrides[msg.ack_token] = ConsumerVerdict.REJECT
                continue
            intent_res = EntitySyncOutboundIntent.from_json_dict(
                {str(k): v for k, v in decoded.items()}
            )
            if intent_res.is_err:
                overrides[msg.ack_token] = ConsumerVerdict.REJECT
                continue
            valid_pairs.append((msg.ack_token, intent_res.unwrap()))

        if valid_pairs:
            outcomes = await self._outbound.dispatch_batch([item for _, item in valid_pairs])
            failed_count = 0
            for (ack_token, _), outcome in zip(valid_pairs, outcomes, strict=True):
                if outcome.requires_broker_nack:
                    overrides[ack_token] = ConsumerVerdict.NACK
                if outcome.error_code is not None:
                    failed_count += 1
            if failed_count > 0:
                logger.warning(
                    "entity_sync_outbound_batch_partial_failure",
                    total=len(outcomes),
                    failed=failed_count,
                )
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK, overrides=overrides
        )


def _resolve_route_repo(context: RuntimeContext) -> EntitySyncRouteRepositoryPort:
    return (
        context.sync_route_repo
        if context.sync_route_repo is not None
        else DatabaseProviderEntitySyncRouteRepository(context.db_provider)
    )


def _build_outbound_processor(context: RuntimeContext) -> ConsumerOutboundSyncProcessor:
    consumer_repo = DatabaseProviderConsumerRepository(context.db_provider)
    adapters = build_consumer_outbound_adapters(context.http_client)

    async def _resolve_headers(
        conn: ConnectionSpec,
    ) -> Result[Mapping[str, str], DomainError]:
        auth_res = await context.resolve_http_auth(conn)
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        return Result.ok(auth_res.unwrap().headers)

    return ConsumerOutboundSyncProcessor(
        consumer_repo=consumer_repo,
        gem_repo=context.gem_repo,
        connection_repo=context.connection_repo,
        delivery_executor=context.delivery_executor,
        adapters=adapters,
        auth_headers_resolver=_resolve_headers,
        clock=context.clock,
    )


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble ConsumerInitialPushActivities for worker registration."""
    return (
        ConsumerInitialPushActivities(
            consumer_repo=DatabaseProviderConsumerRepository(context.db_provider),
            gem_repo=context.gem_repo,
            route_repo=_resolve_route_repo(context),
            outbound_processor=_build_outbound_processor(context),
            clock=context.clock,
        ),
    )


def build_entity_sync_inbound_handler(
    context: RuntimeContext,
) -> BatchMessageHandler:
    """Factory for Flow-4 DIRECT_INGEST Kafka Step-1 inbound consumer."""
    processor = ConsumerInboundSyncProcessor(
        consumer_repo=DatabaseProviderConsumerRepository(context.db_provider),
        gem_repo=context.gem_repo,
        route_repo=_resolve_route_repo(context),
        intent_publisher=KafkaEntitySyncIntentPublisher(publisher=context.message_publisher),
        clock=context.clock,
    )
    return EntitySyncInboundStreamHandler(
        inbound_processor=processor,
        raw_event_repo=context.raw_event_repo,
        clock=context.clock,
    ).handle_batch


def build_entity_sync_outbound_handler(
    context: RuntimeContext,
) -> BatchMessageHandler:
    """Factory for Flow-4 DIRECT_INGEST Kafka Step-2 outbound consumer."""
    return EntitySyncOutboundStreamHandler(
        outbound_processor=_build_outbound_processor(context)
    ).handle_batch


__all__ = [
    "EntitySyncInboundStreamHandler",
    "EntitySyncOutboundStreamHandler",
    "KafkaEntitySyncIntentPublisher",
    "build_activities",
    "build_entity_sync_inbound_handler",
    "build_entity_sync_outbound_handler",
]
