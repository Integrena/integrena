"""Producer-only Kafka adapter implementing Layer-1 RawEventReplayDispatcherPort."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

import structlog

from api.adapters._webhook_replay_envelope import (
    build_replayed_data_webhook_envelope,
    load_raw_event_payload,
)
from audit.stream_archive.ports import TieredPayloadReaderPort, parse_hot_audit_ref
from connections import ConnectionRepositoryPort
from pubsub import (
    KAFKA_APP_SLUG_HEADER,
    KAFKA_ENDPOINT_SLUG_HEADER,
    KAFKA_PARENT_TRACE_ID_HEADER,
    KAFKA_REPLAY_ID_HEADER,
    KAFKA_TENANT_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    MessagePublisherPort,
    PublishReceipt,
    PubSubEnvelope,
    data_webhook_ingress_topic_for,
    validate_topic_name,
)
from replay import (
    RawEventReplayDispatcherPort,
    RawEventReplayReceipt,
    RawEventReplayRequest,
    ReplayExecutionEngine,
)
from security import scrub_string_value
from seedwork import (
    AuthorizationError,
    DomainError,
    JsonDict,
    Result,
    TransientError,
    ValidationError,
    utc_now,
)
from storage import ObjectStoragePort
from webhooks import DATA_WEBHOOK_EVENT_TYPE, WebhookEndpointRepositoryPort

logger = structlog.get_logger(__name__)

STREAM_EVENT_TYPE_PREFIX = "stream:"
KAFKA_RAW_EVENT_REPLAY_EVENT_TYPE = "platform.raw_event.replay.v1"
DEFAULT_REPLAY_PUBLISH_TIMEOUT_SECONDS = 2.0


def _extract_stream_frames(payload: JsonDict) -> list[bytes]:
    raw_events = payload.get("events")
    if isinstance(raw_events, list) and raw_events and all(isinstance(i, dict) for i in raw_events):
        return [
            json.dumps(item, sort_keys=True, separators=(",", ":")).encode("utf-8")
            for item in raw_events
        ]
    return [json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")]


class KafkaRawEventReplayDispatcher(RawEventReplayDispatcherPort):
    """Republishes captured RawEventAudit payloads to Kafka matching each consumer's wire contract."""

    def __init__(
        self,
        publisher: MessagePublisherPort,
        *,
        object_storage: ObjectStoragePort | None = None,
        tiered_payload_reader: TieredPayloadReaderPort | None = None,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
        default_app_slug: str | None = None,
        topic_by_event_type: Mapping[str, str] | None = None,
        require_tenant_id: bool = False,
        tenant_scope_resolver: Callable[[], tuple[str, str] | None] | None = None,
        publish_timeout_seconds: float = DEFAULT_REPLAY_PUBLISH_TIMEOUT_SECONDS,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._publisher = publisher
        self._storage = object_storage
        self._tiered_reader = tiered_payload_reader
        self._webhooks = webhook_endpoint_repo
        self._connections = connection_repo
        self._default_app_slug = default_app_slug.strip() if default_app_slug else None
        self._topic_by_event_type: dict[str, str] = {
            k.strip().lower(): validate_topic_name(v)
            for k, v in (topic_by_event_type or {}).items()
            if k.strip() and v.strip()
        }
        self._require_tenant_id = require_tenant_id
        self._tenant_scope_resolver = tenant_scope_resolver
        self._publish_timeout_seconds = max(0.05, float(publish_timeout_seconds))
        self._clock = clock
        self._started = False
        self._start_lock = asyncio.Lock()

    async def _ensure_started(self) -> None:
        if self._started:
            return
        async with self._start_lock:
            if self._started:
                return
            await asyncio.wait_for(self._publisher.start(), timeout=self._publish_timeout_seconds)
            self._started = True

    def _resolve_direct_stream_topic(
        self, event_type: str, source_stream_ref: str | None = None
    ) -> Result[str | None, DomainError]:
        ev_key = event_type.strip().lower()
        if ev_key in self._topic_by_event_type:
            return Result.ok(self._topic_by_event_type[ev_key])
        if ev_key.startswith(STREAM_EVENT_TYPE_PREFIX):
            raw_topic = event_type.strip()[len(STREAM_EVENT_TYPE_PREFIX) :].strip()
            try:
                return Result.ok(validate_topic_name(raw_topic))
            except ValueError as exc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_REPLAY_STREAM_TOPIC",
                        message=str(exc),
                        remediation_hint="Verify the captured stream:<topic> event_type.",
                    )
                )
        if source_stream_ref and source_stream_ref.strip():
            parsed_res = parse_hot_audit_ref(source_stream_ref)
            if parsed_res.is_err:
                return Result.fail(parsed_res.unwrap_err())
            parsed_topic = parsed_res.unwrap().topic
            try:
                return Result.ok(validate_topic_name(parsed_topic))
            except ValueError as exc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_REPLAY_STREAM_TOPIC",
                        message=str(exc),
                        remediation_hint="Verify the captured source_stream_ref topic.",
                    )
                )
        return Result.ok(None)

    def _base_headers(
        self,
        request: RawEventReplayRequest,
        *,
        tenant_id: str | None,
        app_slug: str | None,
    ) -> dict[str, str]:
        headers: dict[str, str] = {
            KAFKA_TRACE_ID_HEADER: request.new_trace_id,
            KAFKA_PARENT_TRACE_ID_HEADER: request.parent_trace_id,
            KAFKA_ENDPOINT_SLUG_HEADER: request.source_system,
        }
        if request.replay_id:
            headers[KAFKA_REPLAY_ID_HEADER] = request.replay_id
        if tenant_id:
            headers[KAFKA_TENANT_ID_HEADER] = tenant_id
        if app_slug:
            headers[KAFKA_APP_SLUG_HEADER] = app_slug
        return headers

    async def _publish_envelope(
        self, *, topic: str, envelope: PubSubEnvelope, raw_event_id: str, new_trace_id: str
    ) -> Result[PublishReceipt, DomainError]:
        try:
            await self._ensure_started()
            return await asyncio.wait_for(
                self._publisher.publish(f"kafka://{topic}", envelope),
                timeout=self._publish_timeout_seconds,
            )
        except TimeoutError:
            logger.error(
                "raw_event_replay_kafka_timeout",
                raw_event_id=raw_event_id,
                topic=topic,
                new_trace_id=new_trace_id,
            )
            return Result.fail(
                TransientError(
                    code="REPLAY_BROKER_UNAVAILABLE",
                    message=f"Timed out publishing raw event replay to topic '{topic}'.",
                    remediation_hint="Verify Kafka/Redpanda broker health and retry.",
                )
            )
        except (OSError, RuntimeError, ValueError) as exc:
            logger.exception(
                "raw_event_replay_kafka_failed",
                raw_event_id=raw_event_id,
                topic=topic,
                new_trace_id=new_trace_id,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="REPLAY_BROKER_UNAVAILABLE",
                    message="Message broker unavailable during raw event replay.",
                    remediation_hint="Verify Kafka/Redpanda broker health and retry.",
                )
            )

    def _build_receipt(
        self, request: RawEventReplayRequest, receipt: PublishReceipt
    ) -> RawEventReplayReceipt:
        return RawEventReplayReceipt(
            raw_event_id=request.raw_event_id,
            new_trace_id=request.new_trace_id,
            execution_engine=ReplayExecutionEngine.KAFKA_STREAM,
            destination=f"{receipt.topic}:{receipt.partition}:{receipt.offset}",
        )

    async def _create_and_publish(
        self,
        *,
        topic: str,
        event_type: str,
        payload_bytes: bytes,
        partition_key: str,
        headers: dict[str, str],
        now_utc: datetime,
        request: RawEventReplayRequest,
    ) -> Result[PublishReceipt, DomainError]:
        wire_res = PubSubEnvelope.create(
            event_type=event_type,
            payload_bytes=payload_bytes,
            partition_key=partition_key,
            correlation_id=request.correlation_id or request.new_trace_id,
            headers=headers,
            produced_at_utc=now_utc,
        )
        if wire_res.is_err:
            return Result.fail(wire_res.unwrap_err())
        return await self._publish_envelope(
            topic=topic,
            envelope=wire_res.unwrap(),
            raw_event_id=request.raw_event_id,
            new_trace_id=request.new_trace_id,
        )

    async def replay_raw_event(
        self, request: RawEventReplayRequest
    ) -> Result[RawEventReplayReceipt, DomainError]:
        active_scope = self._tenant_scope_resolver() if self._tenant_scope_resolver else None
        raw_tenant = request.tenant_id or (active_scope[0] if active_scope is not None else None)
        tenant_id = raw_tenant.strip() if raw_tenant and raw_tenant.strip() else None
        if self._require_tenant_id and tenant_id is None:
            return Result.fail(
                AuthorizationError(
                    code="MISSING_TENANT_CONTEXT",
                    message="Multi-tenant raw-event replay requires an authenticated tenant_id.",
                    remediation_hint="Invoke replay with a tenant-scoped operator token.",
                )
            )
        raw_app = (
            request.app_slug
            or (active_scope[1] if active_scope is not None else None)
            or self._default_app_slug
        )
        app_slug = raw_app.strip() if raw_app and raw_app.strip() else None

        payload_res = await load_raw_event_payload(
            request,
            object_storage=self._storage,
            tiered_payload_reader=self._tiered_reader,
        )
        if payload_res.is_err:
            return Result.fail(payload_res.unwrap_err())
        raw_bytes, decoded = payload_res.unwrap()

        topic_res = self._resolve_direct_stream_topic(request.event_type, request.source_stream_ref)
        if topic_res.is_err:
            return Result.fail(topic_res.unwrap_err())
        direct_topic = topic_res.unwrap()
        now_utc = self._clock().astimezone(UTC)
        headers = self._base_headers(request, tenant_id=tenant_id, app_slug=app_slug)

        if direct_topic is None:
            env_res = await build_replayed_data_webhook_envelope(
                request,
                raw_bytes=raw_bytes,
                decoded=decoded,
                webhook_endpoint_repo=self._webhooks,
                connection_repo=self._connections,
                object_storage=self._storage,
                tenant_id=tenant_id,
                app_slug=app_slug,
                now_utc=now_utc,
            )
            if env_res.is_err:
                return Result.fail(env_res.unwrap_err())
            webhook_env = env_res.unwrap()
            pub_res = await self._create_and_publish(
                topic=data_webhook_ingress_topic_for(app_slug),
                event_type=DATA_WEBHOOK_EVENT_TYPE,
                payload_bytes=webhook_env.to_wire_bytes(),
                partition_key=webhook_env.partition_key,
                headers=headers,
                now_utc=now_utc,
                request=request,
            )
            if pub_res.is_err:
                return Result.fail(pub_res.unwrap_err())
            return Result.ok(self._build_receipt(request, pub_res.unwrap()))

        frames = _extract_stream_frames(decoded) if decoded is not None else [raw_bytes]
        last_receipt: PublishReceipt | None = None
        for frame in frames:
            pub_res = await self._create_and_publish(
                topic=direct_topic,
                event_type=request.event_type or KAFKA_RAW_EVENT_REPLAY_EVENT_TYPE,
                payload_bytes=frame,
                partition_key=request.source_system or request.raw_event_id,
                headers=headers,
                now_utc=now_utc,
                request=request,
            )
            if pub_res.is_err:
                return Result.fail(pub_res.unwrap_err())
            last_receipt = pub_res.unwrap()

        if last_receipt is None:
            return Result.fail(
                ValidationError(
                    code="RAW_EVENT_EMPTY_PAYLOAD",
                    message=f"RawEventAudit '{request.raw_event_id}' produced zero stream frames.",
                )
            )
        return Result.ok(self._build_receipt(request, last_receipt))


__all__ = [
    "STREAM_EVENT_TYPE_PREFIX",
    "KafkaRawEventReplayDispatcher",
]
