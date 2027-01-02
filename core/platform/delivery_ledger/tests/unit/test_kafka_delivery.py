"""Pure unit tests for delivery_ledger.kafka_delivery (JSON objects & JSON arrays)."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping

import pytest

from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
    execute_kafka_ledger_delivery,
    normalize_kafka_audit_payload,
)
from seedwork import DomainError, JsonDict, Result, TransientError


class _StubKafkaPublisher:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.published: list[dict[str, object]] = []

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "platform.command",
        connection: str | None = None,
    ) -> Result[str, DomainError]:
        if self.fail:
            return Result.fail(
                TransientError(
                    code="KAFKA_UNAVAILABLE",
                    message="Broker unreachable.",
                    remediation_hint="Retry when broker recovers.",
                )
            )
        self.published.append(
            {
                "topic": topic,
                "key": key,
                "payload_bytes": payload_bytes,
                "connection": connection,
                "event_type": event_type,
            }
        )
        return Result.ok("offset:42")


class _StubDeliveryExecutor(DeliveryExecutorPort):
    def __init__(self) -> None:
        self.requests: list[DeliveryExecutionRequest] = []
        self.failures: list[DeliveryTransportFailure] = []

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        self.requests.append(request)
        send_res = await send_fn()
        if send_res.is_err:
            failure = send_res.unwrap_err()
            self.failures.append(failure)
            return Result.fail(failure.error)
        outcome = send_res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_test",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=request.transport,
                external_ack_id=outcome.external_ack_id,
                http_status_code=outcome.http_status_code,
                response_payload_json=outcome.response_payload_json,
            )
        )


def test_normalize_kafka_audit_payload_wraps_json_array_as_dict() -> None:
    arr = [{"itemId": "ITEM-1", "status": "SUCCESS"}]
    raw = json.dumps(arr).encode("utf-8")
    audit = normalize_kafka_audit_payload(
        topic="ORDERS_OUTBOUND",
        key="ITEM-1",
        payload_bytes=raw,
    )
    assert audit == {"topic": "ORDERS_OUTBOUND", "key": "ITEM-1", "items": arr}


def test_normalize_kafka_audit_payload_preserves_json_object() -> None:
    obj: JsonDict = {"batch_id": "ig_b_1", "count": 5}
    raw = json.dumps(obj).encode("utf-8")
    audit = normalize_kafka_audit_payload(
        topic="STATUS",
        key="ITEM-1",
        payload_bytes=raw,
        audit_payload_json=obj,
    )
    assert audit == obj


@pytest.mark.asyncio
async def test_execute_kafka_ledger_delivery_publishes_raw_array_with_dict_audit() -> None:
    publisher = _StubKafkaPublisher()
    executor = _StubDeliveryExecutor()
    raw_array = b'[{"itemId":"ITEM-1","kind":"ORDER","entries":[]}]'

    res = await execute_kafka_ledger_delivery(
        kafka_publisher=publisher,
        delivery_executor=executor,
        connection="conn-partner",
        topic="ORDERS_OUTBOUND",
        key="ITEM-1",
        event_type="platform.order.result",
        idempotency_key="ord:ig_b_1:trk_1:terminal",
        target_system="partner_a",
        entity_type="ORDER_COMMAND",
        entity_id="ig_cmd_1",
        contains_pii=False,
        record_count=1,
        payload_bytes=raw_array,
        correlation_id="req-1",
    )

    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.external_ack_id == "offset:42"
    assert publisher.published[0]["payload_bytes"] == raw_array
    assert executor.requests[0].transport is DeliveryTransport.KAFKA
    assert executor.requests[0].entity_type == "ORDER_COMMAND"
    assert executor.requests[0].entity_id == "ig_cmd_1"
    assert executor.requests[0].contains_pii is False
    assert executor.requests[0].payload_bytes == raw_array
    assert isinstance(executor.requests[0].request_payload_json, dict)
    assert executor.requests[0].request_payload_json["topic"] == "ORDERS_OUTBOUND"
    assert isinstance(executor.requests[0].request_payload_json["items"], list)


@pytest.mark.asyncio
async def test_execute_kafka_ledger_delivery_propagates_retryable_failure() -> None:
    publisher = _StubKafkaPublisher(fail=True)
    executor = _StubDeliveryExecutor()

    res = await execute_kafka_ledger_delivery(
        kafka_publisher=publisher,
        delivery_executor=executor,
        topic="ORDERS_OUTBOUND",
        key="ITEM-1",
        event_type="platform.order.result",
        idempotency_key="ord:ig_b_1:trk_1:terminal",
        target_system="partner_a",
        entity_type="ORDER_COMMAND",
        entity_id="ig_cmd_1",
        contains_pii=False,
        record_count=1,
        payload_bytes=b"[]",
    )

    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_UNAVAILABLE"
    assert executor.failures[0].is_retryable is True
