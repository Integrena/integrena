"""Live Redpanda/Kafka Layer-1 contract tests for single-poller publish, consume, DLQ, and drain."""

from __future__ import annotations

import asyncio
import os
import secrets
import threading
from collections.abc import Sequence

import pytest

from pubsub import (
    BatchDisposition,
    ConsumerVerdict,
    KafkaBatchConsumer,
    KafkaConsumerConfig,
    KafkaMessagePublisher,
    KafkaProducerConfig,
    PubSubEnvelope,
    ReceivedMessage,
)

_LIVE_INFRA_ENABLED = os.environ.get("INTEGRENA_LIVE_INFRA_TESTS") == "1"
_BOOTSTRAP = os.environ.get("INTEGRENA_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")


@pytest.mark.integration
@pytest.mark.skipif(
    not _LIVE_INFRA_ENABLED,
    reason="Set INTEGRENA_LIVE_INFRA_TESTS=1 to run live Redpanda/Kafka contract tests.",
)
@pytest.mark.asyncio
async def test_kafka_single_poller_burst_dlq_drain_live() -> None:
    run_tag = secrets.token_hex(6)
    topic = f"integrena.test.contract.{run_tag}"
    dlq_topic = f"{topic}.dlq"
    client_id = f"live-contract-{run_tag}"

    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers=_BOOTSTRAP,
            client_id=client_id,
            linger_ms=5,
            request_timeout_ms=10_000,
            delivery_timeout_ms=15_000,
        )
    )
    envelopes = [
        PubSubEnvelope.create(
            event_type="platform.contract.probe",
            payload_bytes=f'{{"seq":{i},"poison":{str(i == 7).lower()}}}'.encode(),
            partition_key=f"pk-{i % 4}",
        ).unwrap()
        for i in range(40)
    ]

    try:
        results = await asyncio.gather(*(pub.publish(f"kafka://{topic}", env) for env in envelopes))
        assert all(res.is_ok for res in results), (
            f"Publish failures: {[r for r in results if r.is_err]}"
        )
        receipts = [res.unwrap() for res in results]
        assert len(receipts) == 40
        assert all(
            r.offset is not None and r.offset >= 0 and r.partition is not None and r.partition >= 0
            for r in receipts
        )
    finally:
        await pub.close()

    # Single poller thread must exit cleanly after close()
    leaked = [t for t in threading.enumerate() if t.name == f"kafka-poll-{client_id[:32]}"]
    assert leaked == []

    # Consume all 40 messages, routing poison item (#7) to real DLQ topic
    dlq_pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers=_BOOTSTRAP,
            client_id=f"live-dlq-{run_tag}",
            request_timeout_ms=10_000,
            delivery_timeout_ms=15_000,
        )
    )
    acked_seqs: set[int] = set()
    rejected_seqs: set[int] = set()

    async def _handler(msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        overrides: dict[str, ConsumerVerdict] = {}
        for msg in msgs:
            text = msg.payload_bytes.decode("utf-8")
            if '"poison":true' in text:
                overrides[msg.ack_token] = ConsumerVerdict.REJECT
                rejected_seqs.add(7)
            else:
                assert msg.offset is not None
                acked_seqs.add(msg.offset)
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK,
            overrides=overrides,
        )

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(
            bootstrap_servers=_BOOTSTRAP,
            group_id=f"live-contract-grp-{run_tag}",
            auto_offset_reset="earliest",
            max_batch_size=50,
            max_batch_wait_ms=500,
            dlq_destination_uri=f"kafka://{dlq_topic}",
        ),
        source_uri=f"kafka://{topic}",
        handler=_handler,
        dlq_publisher=dlq_pub,
    )
    await consumer.start()
    try:
        total_committed = 0
        for _ in range(25):
            res = await consumer.consume_once()
            assert res.is_ok, f"Consume failed: {res.unwrap_err()}"
            total_committed += res.unwrap()
            if total_committed >= 40:
                break
            await asyncio.sleep(0.2)
        assert total_committed == 40
        assert rejected_seqs == {7}
    finally:
        await consumer.stop()
        await dlq_pub.close()
