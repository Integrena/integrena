"""Reusable Two-Phase Idempotent Kafka / Broker JSON Delivery Helper (objects & arrays)."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import Protocol

from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from delivery_ledger.ports import DeliveryExecutorPort
from seedwork import DomainError, JsonDict, JsonValue, Result


class BrokerJsonPublisherPort[TConn](Protocol):
    """Structural broker JSON publisher port satisfied by ``connections.JsonMessagePublisherPort``."""

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "platform.command",
        connection: TConn | None = None,
    ) -> Result[str, DomainError]: ...


def normalize_kafka_audit_payload(
    *,
    topic: str,
    key: str,
    payload_bytes: bytes,
    audit_payload_json: JsonValue | None = None,
) -> JsonDict | None:
    """Normalize a JSON object or JSON array into a ``JsonDict`` audit record for ``delivery_ledger``.

    Wire ``payload_bytes`` is always transmitted verbatim (including top-level JSON arrays ``[...]``).
    For ledger audit storage, JSON dicts are stored directly and JSON arrays are wrapped cleanly as
    ``{"topic": topic, "key": key, "items": [...]}``.
    """
    parsed: JsonValue | None = audit_payload_json
    if parsed is None:
        try:
            decoded: object = json.loads(payload_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return None
        if isinstance(decoded, dict):
            return {str(k): v for k, v in decoded.items()}
        if isinstance(decoded, list):
            return {"topic": topic, "key": key, "items": decoded}
        if decoded is None or isinstance(decoded, (str, int, float, bool)):
            return {"topic": topic, "key": key, "value": decoded}
        return None
    if isinstance(parsed, dict):
        return dict(parsed)
    if isinstance(parsed, list):
        return {"topic": topic, "key": key, "items": list(parsed)}
    return {"topic": topic, "key": key, "value": parsed}


async def execute_kafka_ledger_delivery[TConn](
    *,
    kafka_publisher: BrokerJsonPublisherPort[TConn],
    delivery_executor: DeliveryExecutorPort,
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
    connection: TConn | None = None,
    audit_payload_json: JsonValue | None = None,
    correlation_id: str | None = None,
    headers: Mapping[str, str] | None = None,
    fallback_ack_id: str | None = None,
    is_retryable_fn: Callable[[DomainError], bool] | None = None,
) -> Result[DeliveryReceipt, DomainError]:
    """Execute one crash-safe Two-Phase Delivery Ledger Kafka publish (supports objects & arrays)."""
    retryable_check = is_retryable_fn or (lambda err: err.retryable)
    audit_dict = normalize_kafka_audit_payload(
        topic=topic,
        key=key,
        payload_bytes=payload_bytes,
        audit_payload_json=audit_payload_json,
    )

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        pub_res = await kafka_publisher.publish_json(
            topic=topic,
            key=key,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            headers=headers,
            event_type=event_type,
            connection=connection,
        )
        if pub_res.is_err:
            err = pub_res.unwrap_err()
            return Result.fail(
                DeliveryTransportFailure(
                    error=err,
                    is_retryable=retryable_check(err),
                )
            )
        msg_ack = pub_res.unwrap()
        return Result.ok(
            DeliveryTransportOutcome(
                external_ack_id=msg_ack or fallback_ack_id,
                response_payload_json={"topic": topic, "message_id": msg_ack},
            )
        )

    return await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=idempotency_key,
            target_system=target_system,
            transport=DeliveryTransport.KAFKA,
            entity_type=entity_type,
            entity_id=entity_id,
            contains_pii=contains_pii,
            record_count=record_count,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            request_payload_json=audit_dict,
            payload_extension="json",
        ),
        _send,
    )


__all__ = [
    "BrokerJsonPublisherPort",
    "execute_kafka_ledger_delivery",
    "normalize_kafka_audit_payload",
]
