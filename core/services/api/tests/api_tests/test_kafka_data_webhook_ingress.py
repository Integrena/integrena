"""Unit tests for KafkaDataWebhookIngressAdapter (K-01 backpressure, multi-tenant, multi-app)."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from api.adapters.data_webhook_ingress import KafkaDataWebhookIngressAdapter
from pubsub import (
    DATA_WEBHOOK_INGRESS_TOPIC,
    KAFKA_APP_SLUG_HEADER,
    KAFKA_TENANT_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    MessagePublisherPort,
    PublishReceipt,
    PubSubEnvelope,
)
from seedwork import DomainError, Result, TransientError
from webhooks import DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE, DataWebhookEnvelope

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _FakePublisher(MessagePublisherPort):
    def __init__(
        self,
        *,
        delay_seconds: float = 0.0,
        fail_result: DomainError | None = None,
        raise_exc: Exception | None = None,
    ) -> None:
        self._delay = delay_seconds
        self._fail_result = fail_result
        self._raise_exc = raise_exc
        self.started = 0
        self.flushed = 0
        self.closed = 0
        self.published: list[tuple[str, PubSubEnvelope]] = []

    async def start(self) -> None:
        self.started += 1

    async def publish(
        self, destination_uri: str, envelope: PubSubEnvelope
    ) -> Result[PublishReceipt, DomainError]:
        if self._delay > 0:
            await asyncio.sleep(self._delay)
        if self._raise_exc is not None:
            raise self._raise_exc
        if self._fail_result is not None:
            return Result.fail(self._fail_result)
        self.published.append((destination_uri, envelope))
        topic = destination_uri.removeprefix("kafka://")
        return Result.ok(
            PublishReceipt(
                destination_uri=destination_uri,
                topic=topic,
                message_id=envelope.event_id,
                broker_ref="kafka:0:1",
                partition=0,
                offset=len(self.published) - 1,
            )
        )

    async def publish_batch(
        self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
    ) -> Result[tuple[PublishReceipt, ...], DomainError]:
        _ = (destination_uri, envelopes)
        return Result.ok(())

    async def flush(self) -> None:
        self.flushed += 1

    async def close(self) -> None:
        self.closed += 1


def _sample_envelope(
    *,
    tenant_id: str | None = None,
    app_slug: str | None = None,
) -> DataWebhookEnvelope:
    raw = b'{"external_id":"REC-1"}'
    return DataWebhookEnvelope.from_raw_bytes(
        trace_id="ig_trc_100",
        correlation_id="corr-100",
        endpoint_slug="erp-hook",
        event_name="record.updated",
        connection_id="ig_con_1",
        entity_id="ig_ent_1",
        canonical_entity_type="SAMPLE_RECORD",
        external_dedup_key="dedup-100",
        payload_sha256=hashlib.sha256(raw).hexdigest(),
        raw_body=raw,
        bronze_uri=None,
        payload_bytes=len(raw),
        received_at_utc=_NOW,
        records_count=1,
        tenant_id=tenant_id,
        app_slug=app_slug,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_data_webhook_ingress_routes_single_tenant_default_topic() -> None:
    pub = _FakePublisher()
    adapter = KafkaDataWebhookIngressAdapter(pub, publish_timeout_seconds=1.0)
    res = await adapter.enqueue_data_webhook(_sample_envelope())
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.topic == DATA_WEBHOOK_INGRESS_TOPIC
    assert receipt.offset == 0
    dest, wire_env = pub.published[0]
    assert dest == f"kafka://{DATA_WEBHOOK_INGRESS_TOPIC}"
    headers = dict(wire_env.headers)
    assert headers[KAFKA_TRACE_ID_HEADER] == "ig_trc_100"
    assert KAFKA_TENANT_ID_HEADER not in headers
    await adapter.aclose()
    assert pub.flushed == 1
    assert pub.closed == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_data_webhook_ingress_stamps_multi_tenant_app_headers() -> None:
    pub = _FakePublisher()
    adapter = KafkaDataWebhookIngressAdapter(pub, publish_timeout_seconds=1.0)
    res = await adapter.enqueue_data_webhook(
        _sample_envelope(tenant_id="tenant-alpha", app_slug="billing")
    )
    assert res.is_ok
    dest, wire_env = pub.published[0]
    assert dest == f"kafka://{DATA_WEBHOOK_INGRESS_TOPIC}.billing"
    headers = dict(wire_env.headers)
    assert headers[KAFKA_TENANT_ID_HEADER] == "tenant-alpha"
    assert headers[KAFKA_APP_SLUG_HEADER] == "billing"
    assert wire_env.partition_key is not None
    assert wire_env.partition_key.startswith("tenant-alpha:")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_data_webhook_ingress_returns_503_on_timeout_k01() -> None:
    pub = _FakePublisher(delay_seconds=0.3)
    adapter = KafkaDataWebhookIngressAdapter(pub, publish_timeout_seconds=0.05)
    res = await adapter.enqueue_data_webhook(_sample_envelope())
    err = res.unwrap_err()
    assert isinstance(err, TransientError)
    assert err.code == DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE
    assert err.retry_after_seconds == 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_data_webhook_ingress_returns_503_on_broker_error_k01() -> None:
    pub_err = _FakePublisher(
        fail_result=TransientError(
            code="BROKER_DISCONNECTED",
            message="internal-broker-01.vpc.local:9092 SASL failure",
            remediation_hint="Retry",
        )
    )
    adapter = KafkaDataWebhookIngressAdapter(pub_err, publish_timeout_seconds=1.0)
    err = (await adapter.enqueue_data_webhook(_sample_envelope())).unwrap_err()
    assert err.code == DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE
    assert "internal-broker-01" not in err.message

    pub_exc = _FakePublisher(raise_exc=ConnectionError("refused"))
    adapter_exc = KafkaDataWebhookIngressAdapter(pub_exc, publish_timeout_seconds=1.0)
    err2 = (await adapter_exc.enqueue_data_webhook(_sample_envelope())).unwrap_err()
    assert err2.code == DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_data_webhook_ingress_applies_default_app_slug_dedicated() -> None:
    pub = _FakePublisher()
    adapter = KafkaDataWebhookIngressAdapter(
        pub, publish_timeout_seconds=1.0, default_app_slug="billing"
    )
    res = await adapter.enqueue_data_webhook(_sample_envelope(app_slug=None))
    assert res.is_ok
    dest, wire_env = pub.published[0]
    assert dest == f"kafka://{DATA_WEBHOOK_INGRESS_TOPIC}.billing"
    assert dict(wire_env.headers)[KAFKA_APP_SLUG_HEADER] == "billing"
