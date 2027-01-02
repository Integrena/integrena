"""Industry-agnostic outbound result delivery over HTTP/Webhook and Kafka (Root 2)."""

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
from connectors.runtime._result_http_target import resolve_result_http_target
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

DEFAULT_RESULT_TOPIC = "outbound.command_results"
DEFAULT_TARGET_SYSTEM = "external"


@dataclass(frozen=True, slots=True)
class TopicMessage:
    """One idempotent outbound Kafka message destined for an external topic."""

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


class KafkaTargetPort(Protocol):
    """Narrow structural port satisfied by worker RuntimeContext for Kafka topic publishing."""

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


async def resolve_kafka_target(
    ctx: KafkaTargetPort,
    *,
    categories: str | tuple[str, ...],
    slug: str | None = None,
    target_label: str = "Kafka",
    default_target_system: str = DEFAULT_TARGET_SYSTEM,
) -> tuple[ConnectionSpec | None, str]:
    """Resolve optional active Kafka connection and normalized target_system identifier."""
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


async def publish_topic_messages(
    ctx: KafkaTargetPort,
    *,
    connection: ConnectionSpec | None,
    target_system: str,
    messages: Sequence[TopicMessage],
) -> Result[tuple[DeliveryReceipt, ...], DomainError]:
    """Publish one or more Kafka topic messages through idempotent DeliveryLedger delivery."""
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
class ResultPayloadPart:
    """One size-bounded JSON part for outbound result delivery."""

    payload_dict: JsonDict
    payload_bytes: bytes
    record_count: int


@dataclass(frozen=True)
class ResultDeliveryRequest:
    """Industry-agnostic request to deliver result parts to a configured connection."""

    batch_id: str
    external_batch_id: str
    source_system: str
    result_transport: ConnectionProtocol
    result_target: str | None
    entity_type: str
    event_kind: str
    idempotency_key: str
    correlation_id: str
    command_count: int
    parts: tuple[ResultPayloadPart, ...]
    connection_category: str = "INTEGRATION"
    default_kafka_topic: str = DEFAULT_RESULT_TOPIC
    error_code_prefix: str = "RESULT"
    target_label: str = "Result"
    event_type_prefix: str = "command_result"
    contains_pii: bool = True


class ResultDeliveryTransportPort(Protocol):
    """Root-2 idempotent outbound result delivery transport (HTTP/Webhook or Kafka)."""

    async def deliver(self, req: ResultDeliveryRequest) -> Result[DeliveryReceipt, DomainError]: ...


class OutboundResultDeliveryTransport(ResultDeliveryTransportPort):
    """Idempotent outbound result transport over HTTP/Webhook (SSRF-checked) and Kafka."""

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

    async def deliver(self, req: ResultDeliveryRequest) -> Result[DeliveryReceipt, DomainError]:
        all_conns = await self._connections.list_connections()
        source_slug = req.source_system.strip().lower()
        if req.result_transport is ConnectionProtocol.KAFKA:
            return await self._deliver_kafka(all_conns, source_slug=source_slug, req=req)
        return await self._deliver_http(all_conns, source_slug=source_slug, req=req)

    async def _deliver_http(
        self,
        all_conns: Sequence[ConnectionSpec],
        *,
        source_slug: str,
        req: ResultDeliveryRequest,
    ) -> Result[DeliveryReceipt, DomainError]:
        prefix = req.error_code_prefix.strip().upper() or "RESULT"
        target_res = resolve_result_http_target(
            all_conns,
            source_slug=source_slug,
            connection_category=req.connection_category,
            batch_id=req.batch_id,
            source_system=req.source_system,
            result_target=req.result_target,
            error_code_prefix=prefix,
            target_label=req.target_label,
        )
        if target_res.is_err:
            return Result.fail(target_res.unwrap_err())
        conn, target_url = target_res.unwrap()

        auth_headers: dict[str, str] = {}
        if conn is not None:
            auth_res = await resolve_connection_auth(
                connection_id=conn.id,
                auth_type=conn.auth_type,
                secret_ref=conn.secret_ref,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
                mtls_configured=self._mtls_configured,
            )
            if auth_res.is_err:
                return Result.fail(auth_res.unwrap_err())
            auth_headers = dict(auth_res.unwrap().headers)

        logger.info(
            "outbound_result_delivering",
            batch_id=req.batch_id,
            source_system=req.source_system,
            event_kind=req.event_kind,
            command_count=req.command_count,
            part_count=len(req.parts),
            result_transport=req.result_transport.value,
            correlation_id=scrub_string_value(req.correlation_id),
        )
        event_type = f"{req.event_type_prefix}.{req.event_kind.lower()}"
        total_parts = len(req.parts)
        last_receipt: DeliveryReceipt | None = None
        for idx, part in enumerate(req.parts, start=1):
            part_key = (
                req.idempotency_key if total_parts == 1 else f"{req.idempotency_key}:part:{idx}"
            )
            headers: dict[str, str] = {
                **auth_headers,
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Idempotency-Key": part_key,
                "X-Correlation-Id": sanitize_header_value(req.correlation_id),
                "X-Event-Type": event_type,
            }
            part_res = await execute_http_ledger_delivery(
                http_client=self._http,
                delivery_executor=self._delivery,
                endpoint_url=target_url,
                headers=headers,
                idempotency_key=part_key,
                target_system=req.source_system,
                entity_type=req.entity_type,
                entity_id=req.batch_id,
                record_count=part.record_count,
                payload_dict=part.payload_dict,
                payload_bytes=part.payload_bytes,
                correlation_id=req.correlation_id,
                error_code_prefix=prefix,
                target_label=f"{req.target_label} {req.source_system}",
                extract_ack=lambda body: extract_ack_id(
                    body, fallback=f"{prefix.lower()}:{req.batch_id}"
                ),
                contains_pii=req.contains_pii,
            )
            if part_res.is_err:
                return Result.fail(part_res.unwrap_err())
            last_receipt = part_res.unwrap()
        if last_receipt is None:
            return Result.fail(
                ValidationError(
                    code="EMPTY_RESULT_PARTS",
                    message="No result parts were generated for outbound HTTP delivery.",
                    remediation_hint="Ensure result chunking produces at least one part.",
                )
            )
        return Result.ok(last_receipt)

    async def _deliver_kafka(
        self,
        all_conns: Sequence[ConnectionSpec],
        *,
        source_slug: str,
        req: ResultDeliveryRequest,
    ) -> Result[DeliveryReceipt, DomainError]:
        prefix = req.error_code_prefix.strip().upper() or "RESULT"
        if self._kafka is None:
            return Result.fail(
                TransientError(
                    code=f"KAFKA_{prefix}_PUBLISHER_UNAVAILABLE",
                    message=(
                        f"Kafka publisher is not configured for {req.target_label} result "
                        f"delivery on batch '{req.batch_id}'."
                    ),
                    remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                )
            )
        conn_res = find_active_connection(
            all_conns,
            categories=req.connection_category,
            protocol=ConnectionProtocol.KAFKA,
            slug=source_slug,
            target_label=req.target_label,
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()

        allowed_topics: set[str] = {req.default_kafka_topic}
        default_topic = req.default_kafka_topic
        if conn is not None:
            cfg_val = conn.public_config_json.get("result_topic")
            if isinstance(cfg_val, str) and cfg_val.strip():
                clean_topic = cfg_val.strip()
                allowed_topics.add(clean_topic)
                default_topic = clean_topic
            raw_allowed = conn.public_config_json.get("allowed_result_topics")
            if isinstance(raw_allowed, list):
                for item in raw_allowed:
                    if isinstance(item, str) and item.strip():
                        allowed_topics.add(item.strip())

        topic = (req.result_target or "").strip() or default_topic
        if topic not in allowed_topics:
            return Result.fail(
                ValidationError(
                    code=f"{prefix}_TOPIC_NOT_ALLOWED",
                    message=(
                        f"Kafka result topic '{scrub_string_value(topic)}' is not in the "
                        f"configured {req.target_label} allowlist ({sorted(allowed_topics)})."
                    ),
                    remediation_hint=(
                        "Configure public_config_json.result_topic or allowed_result_topics on "
                        f"the {req.target_label} Kafka connection."
                    ),
                )
            )

        logger.info(
            "outbound_result_delivering",
            batch_id=req.batch_id,
            source_system=req.source_system,
            event_kind=req.event_kind,
            command_count=req.command_count,
            part_count=len(req.parts),
            result_transport=req.result_transport.value,
            correlation_id=scrub_string_value(req.correlation_id),
        )
        event_type = f"{req.event_type_prefix}.{req.event_kind.lower()}"
        total_parts = len(req.parts)
        last_receipt: DeliveryReceipt | None = None
        for idx, part in enumerate(req.parts, start=1):
            part_key = (
                req.idempotency_key if total_parts == 1 else f"{req.idempotency_key}:part:{idx}"
            )
            part_res = await execute_kafka_ledger_delivery(
                kafka_publisher=self._kafka,
                delivery_executor=self._delivery,
                connection=conn,
                topic=topic,
                key=req.external_batch_id,
                event_type=event_type,
                headers={
                    "event_type": event_type,
                    "batch_id": req.batch_id,
                },
                idempotency_key=part_key,
                target_system=req.source_system,
                entity_type=req.entity_type,
                entity_id=req.batch_id,
                contains_pii=req.contains_pii,
                record_count=part.record_count,
                audit_payload_json=part.payload_dict,
                payload_bytes=part.payload_bytes,
                correlation_id=req.correlation_id,
                fallback_ack_id=part_key,
                is_retryable_fn=is_retryable_transport_error,
            )
            if part_res.is_err:
                return Result.fail(part_res.unwrap_err())
            last_receipt = part_res.unwrap()
        if last_receipt is None:
            return Result.fail(
                ValidationError(
                    code="EMPTY_RESULT_PARTS",
                    message="No Kafka result parts were generated for outbound batch delivery.",
                    remediation_hint="Ensure result chunking produces at least one part.",
                )
            )
        return Result.ok(last_receipt)


__all__ = [
    "DEFAULT_RESULT_TOPIC",
    "DEFAULT_TARGET_SYSTEM",
    "KafkaTargetPort",
    "OutboundResultDeliveryTransport",
    "ResultDeliveryRequest",
    "ResultDeliveryTransportPort",
    "ResultPayloadPart",
    "TopicMessage",
    "publish_topic_messages",
    "resolve_kafka_target",
]
