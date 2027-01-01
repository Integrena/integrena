"""Domain-agnostic MDM outbound callback delivery over HTTP/Webhook and Kafka (Root 2)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

import structlog

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    JsonMessagePublisherPort,
    find_active_connection,
    resolve_connection_auth,
)
from connectors.runtime._mdm_http_target import resolve_mdm_http_target
from connectors.runtime.http_delivery import (
    execute_http_ledger_delivery,
    sanitize_header_value,
)
from delivery_ledger import (
    DeliveryExecutorPort,
    DeliveryReceipt,
    execute_kafka_ledger_delivery,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import extract_ack_id, is_retryable_transport_error
from security import scrub_string_value
from seedwork import DomainError, JsonDict, JsonValue, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)

DEFAULT_MDM_CALLBACK_TOPIC = "mdm.command_callbacks"
DEFAULT_MDM_TARGET_SYSTEM = "mdm"


@dataclass(frozen=True, slots=True)
class MdmTopicMessage:
    """One idempotent outbound Kafka message destined for an MDM topic."""

    topic: str
    key: str
    event_type: str
    idempotency_key: str
    entity_type: str
    entity_id: str
    record_count: int
    payload_bytes: bytes
    audit_payload_json: JsonValue | None = None
    correlation_id: str | None = None
    contains_pii: bool = False


class MdmKafkaTargetPort(Protocol):
    """Narrow structural port satisfied by worker RuntimeContext for MDM Kafka publishing."""

    async def find_connection(
        self,
        *,
        categories: str | tuple[str, ...],
        protocol: ConnectionProtocol,
        vendor: str | None = None,
        slug: str | None = None,
        target_label: str = "connection",
    ) -> Result[ConnectionSpec | None, DomainError]: ...

    async def publish_kafka_idempotent(
        self,
        *,
        topic: str,
        key: str,
        event_type: str,
        idempotency_key: str,
        target_system: str,
        record_count: int,
        payload_bytes: bytes,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        connection: ConnectionSpec | None = None,
        audit_payload_json: JsonValue | None = None,
        correlation_id: str | None = None,
    ) -> Result[DeliveryReceipt, DomainError]: ...


async def resolve_mdm_kafka_target(
    ctx: MdmKafkaTargetPort,
    *,
    categories: str | tuple[str, ...],
    slug: str | None = None,
    target_label: str = "MDM Kafka",
    default_target_system: str = DEFAULT_MDM_TARGET_SYSTEM,
) -> tuple[ConnectionSpec | None, str]:
    """Resolve optional active MDM Kafka connection and normalized target_system identifier."""
    res = await ctx.find_connection(
        categories=categories,
        protocol=ConnectionProtocol.KAFKA,
        slug=slug,
        target_label=target_label,
    )
    conn = res.unwrap() if res.is_ok else None
    target_system = (
        conn.vendor.strip().lower()
        if conn is not None and conn.vendor.strip()
        else default_target_system
    )
    return conn, target_system


async def publish_mdm_topic_messages(
    ctx: MdmKafkaTargetPort,
    *,
    connection: ConnectionSpec | None,
    target_system: str,
    messages: Sequence[MdmTopicMessage],
) -> Result[tuple[DeliveryReceipt, ...], DomainError]:
    """Publish one or more MDM Kafka topic messages through idempotent DeliveryLedger delivery."""
    receipts: list[DeliveryReceipt] = []
    for msg in messages:
        res = await ctx.publish_kafka_idempotent(
            connection=connection,
            topic=msg.topic,
            key=msg.key,
            event_type=msg.event_type,
            idempotency_key=msg.idempotency_key,
            target_system=target_system,
            entity_type=msg.entity_type,
            entity_id=msg.entity_id,
            contains_pii=msg.contains_pii,
            record_count=msg.record_count,
            payload_bytes=msg.payload_bytes,
            audit_payload_json=msg.audit_payload_json,
            correlation_id=msg.correlation_id,
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        receipts.append(res.unwrap())
    return Result.ok(tuple(receipts))


@dataclass(frozen=True)
class MdmCallbackPayloadPart:
    """One size-bounded JSON part for MDM outbound callback delivery."""

    payload_dict: JsonDict
    payload_bytes: bytes
    record_count: int


@dataclass(frozen=True)
class MdmCallbackDeliveryRequest:
    """Domain-agnostic request to deliver callback parts to a configured MDM connection."""

    batch_id: str
    external_batch_id: str
    source_system: str
    callback_transport: ConnectionProtocol
    callback_target: str | None
    entity_type: str
    event_kind: str
    idempotency_key: str
    correlation_id: str
    command_count: int
    parts: tuple[MdmCallbackPayloadPart, ...]
    mdm_category: str = "MDM"
    default_kafka_topic: str = DEFAULT_MDM_CALLBACK_TOPIC
    contains_pii: bool = True


class MdmOutboundDeliveryTransport:
    """Idempotent MDM callback transport over HTTP/Webhook (SSRF-checked) and Kafka."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        kafka_publisher: JsonMessagePublisherPort | None = None,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._kafka = kafka_publisher
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def deliver(
        self, req: MdmCallbackDeliveryRequest
    ) -> Result[DeliveryReceipt, DomainError]:
        all_conns = await self._connections.list_connections()
        source_slug = req.source_system.strip().lower()
        if req.callback_transport is ConnectionProtocol.KAFKA:
            return await self._deliver_kafka(all_conns, source_slug=source_slug, req=req)
        if req.callback_transport in (ConnectionProtocol.REST, ConnectionProtocol.WEBHOOK):
            return await self._deliver_http(all_conns, source_slug=source_slug, req=req)
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_MDM_CALLBACK_TRANSPORT",
                message=(
                    f"Unsupported MDM callback transport '{req.callback_transport.value}' "
                    f"for batch '{req.batch_id}'."
                ),
                remediation_hint="Use REST, WEBHOOK, or KAFKA for MDM callback_transport.",
            )
        )

    async def _deliver_http(
        self,
        all_conns: tuple[ConnectionSpec, ...],
        *,
        source_slug: str,
        req: MdmCallbackDeliveryRequest,
    ) -> Result[DeliveryReceipt, DomainError]:
        target_res = resolve_mdm_http_target(
            all_conns,
            source_slug=source_slug,
            mdm_category=req.mdm_category,
            batch_id=req.batch_id,
            source_system=req.source_system,
            callback_target=req.callback_target,
        )
        if target_res.is_err:
            return Result.fail(target_res.unwrap_err())
        mdm_conn, callback_url = target_res.unwrap()

        auth_headers: dict[str, str] = {}
        if mdm_conn is not None:
            auth_res = await resolve_connection_auth(
                connection_id=mdm_conn.id,
                auth_type=mdm_conn.auth_type,
                secret_ref=mdm_conn.secret_ref,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
                mtls_configured=self._mtls_configured,
            )
            if auth_res.is_err:
                return Result.fail(auth_res.unwrap_err())
            auth_headers = dict(auth_res.unwrap().headers)

        logger.info(
            "mdm_command_callback_delivering",
            batch_id=req.batch_id,
            source_system=req.source_system,
            event_kind=req.event_kind,
            command_count=req.command_count,
            part_count=len(req.parts),
            callback_transport=req.callback_transport.value,
            correlation_id=scrub_string_value(req.correlation_id),
        )
        return await self._send_http_parts(
            callback_url=callback_url,
            auth_headers=auth_headers,
            parts=req.parts,
            req=req,
        )

    async def _send_http_parts(
        self,
        *,
        callback_url: str,
        auth_headers: dict[str, str],
        parts: Sequence[MdmCallbackPayloadPart],
        req: MdmCallbackDeliveryRequest,
    ) -> Result[DeliveryReceipt, DomainError]:
        last_receipt: DeliveryReceipt | None = None
        for idx, part in enumerate(parts, start=1):
            part_idem = (
                req.idempotency_key if len(parts) == 1 else f"{req.idempotency_key}:part:{idx}"
            )
            headers: dict[str, str] = {
                **auth_headers,
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Idempotency-Key": part_idem,
                "X-Correlation-Id": sanitize_header_value(req.correlation_id),
                "X-Event-Type": f"mdm.command.{req.event_kind.lower()}",
            }
            part_res = await execute_http_ledger_delivery(
                http_client=self._http,
                delivery_executor=self._delivery,
                endpoint_url=callback_url,
                headers=headers,
                idempotency_key=part_idem,
                target_system=req.source_system,
                entity_type=req.entity_type,
                entity_id=req.batch_id,
                record_count=part.record_count,
                payload_dict=part.payload_dict,
                payload_bytes=part.payload_bytes,
                correlation_id=req.correlation_id,
                error_code_prefix="MDM_CALLBACK",
                target_label=f"MDM {req.source_system}",
                extract_ack=lambda body: extract_ack_id(body, fallback=f"mdm_cb:{req.batch_id}"),
                contains_pii=req.contains_pii,
            )
            if part_res.is_err:
                return Result.fail(part_res.unwrap_err())
            last_receipt = part_res.unwrap()
        if last_receipt is None:
            return Result.fail(
                ValidationError(
                    code="EMPTY_CALLBACK_PARTS",
                    message="No HTTP callback parts were generated for MDM batch delivery.",
                    remediation_hint="Ensure callback chunking produces at least one part.",
                )
            )
        return Result.ok(last_receipt)

    async def _deliver_kafka(
        self,
        all_conns: tuple[ConnectionSpec, ...],
        *,
        source_slug: str,
        req: MdmCallbackDeliveryRequest,
    ) -> Result[DeliveryReceipt, DomainError]:
        if self._kafka is None:
            return Result.fail(
                TransientError(
                    code="KAFKA_MDM_CALLBACK_UNAVAILABLE",
                    message="Kafka publisher is not configured for MDM command callbacks.",
                    remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                )
            )
        conn_res = find_active_connection(
            all_conns,
            categories=req.mdm_category,
            protocol=ConnectionProtocol.KAFKA,
            slug=source_slug,
            target_label="MDM",
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        mdm_kafka_conn = conn_res.unwrap()

        allowed_topics: set[str] = {req.default_kafka_topic}
        default_topic = req.default_kafka_topic
        if mdm_kafka_conn is not None:
            cfg_topic = mdm_kafka_conn.public_config_json.get("callback_topic")
            if isinstance(cfg_topic, str) and cfg_topic.strip():
                default_topic = cfg_topic.strip()
                allowed_topics.add(default_topic)
            extra_topics = mdm_kafka_conn.public_config_json.get("allowed_callback_topics")
            if isinstance(extra_topics, list):
                allowed_topics.update(
                    t.strip() for t in extra_topics if isinstance(t, str) and t.strip()
                )
        topic = (req.callback_target or "").strip() or default_topic
        if "://" in topic or topic not in allowed_topics:
            return Result.fail(
                ValidationError(
                    code="MDM_CALLBACK_TOPIC_NOT_ALLOWED",
                    message=f"Kafka callback topic '{topic}' is not allowlisted for MDM callbacks.",
                    remediation_hint=(
                        "Use the registered MDM callback_topic or allowlist it on the MDM connection."
                    ),
                )
            )

        last_receipt: DeliveryReceipt | None = None
        event_type = f"mdm.command.{req.event_kind.lower()}"
        for idx, part in enumerate(req.parts, start=1):
            part_idem = (
                req.idempotency_key if len(req.parts) == 1 else f"{req.idempotency_key}:part:{idx}"
            )
            part_res = await execute_kafka_ledger_delivery(
                kafka_publisher=self._kafka,
                delivery_executor=self._delivery,
                connection=mdm_kafka_conn,
                topic=topic,
                key=req.external_batch_id,
                event_type=event_type,
                headers={"event_kind": req.event_kind, "batch_id": req.batch_id},
                idempotency_key=part_idem,
                target_system=req.source_system,
                entity_type=req.entity_type,
                entity_id=req.batch_id,
                contains_pii=req.contains_pii,
                record_count=part.record_count,
                audit_payload_json=part.payload_dict,
                payload_bytes=part.payload_bytes,
                correlation_id=req.correlation_id,
                fallback_ack_id=f"mdm_cb:{req.batch_id}",
                is_retryable_fn=is_retryable_transport_error,
            )
            if part_res.is_err:
                return Result.fail(part_res.unwrap_err())
            last_receipt = part_res.unwrap()
        if last_receipt is None:
            return Result.fail(
                ValidationError(
                    code="EMPTY_CALLBACK_PARTS",
                    message="No Kafka callback parts were generated for MDM batch delivery.",
                    remediation_hint="Ensure callback chunking produces at least one part.",
                )
            )
        return Result.ok(last_receipt)


__all__ = [
    "DEFAULT_MDM_CALLBACK_TOPIC",
    "DEFAULT_MDM_TARGET_SYSTEM",
    "MdmCallbackDeliveryRequest",
    "MdmCallbackPayloadPart",
    "MdmKafkaTargetPort",
    "MdmOutboundDeliveryTransport",
    "MdmTopicMessage",
    "publish_mdm_topic_messages",
    "resolve_mdm_kafka_target",
]
