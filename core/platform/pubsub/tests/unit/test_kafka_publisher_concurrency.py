"""Focused SRP unit tests for KafkaMessagePublisher single-poller high-concurrency behavior."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Sequence

import pytest
from confluent_kafka import KafkaError

from pubsub import KafkaMessagePublisher, KafkaProducerConfig, PubSubEnvelope
from pubsub.adapters.kafka._auth import DeliveryCallbackFn


class _DeliveredMessage:
    def __init__(self, *, topic: str, partition: int, offset: int) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def topic(self) -> str | None:
        return self._topic

    def partition(self) -> int | None:
        return self._partition

    def offset(self) -> int | None:
        return self._offset

    def key(self) -> bytes | None:
        return None

    def value(self) -> bytes | None:
        return None

    def headers(self) -> Sequence[tuple[str, bytes | str | None]] | None:
        return None

    def error(self) -> KafkaError | None:
        return None

    def timestamp(self) -> tuple[int, int]:
        return (1, 1700000000000)


class _PollerTrackingProducer:
    """Thread-safe librdkafka producer fake recording which OS threads invoke poll()."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pending: list[tuple[DeliveryCallbackFn, _DeliveredMessage]] = []
        self._offset = 0
        self.poller_thread_ids: set[int] = set()
        self.produce_thread_ids: set[int] = set()
        self.flush_calls = 0

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        on_delivery: DeliveryCallbackFn | None = None,
    ) -> None:
        _ = (value, key, headers)
        with self._lock:
            self.produce_thread_ids.add(threading.get_ident())
            msg = _DeliveredMessage(topic=topic, partition=0, offset=self._offset)
            self._offset += 1
            if on_delivery is not None:
                self._pending.append((on_delivery, msg))

    def poll(self, timeout: float = -1) -> int:
        _ = timeout
        with self._lock:
            self.poller_thread_ids.add(threading.get_ident())
            pending = list(self._pending)
            self._pending.clear()
        for cb, msg in pending:
            cb(None, msg)
        return len(pending)

    def flush(self, timeout: float = -1) -> int:
        _ = timeout
        with self._lock:
            self.flush_calls += 1
            pending = list(self._pending)
            self._pending.clear()
        for cb, msg in pending:
            cb(None, msg)
        return 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_publisher_uses_single_poller_thread_for_concurrent_burst() -> None:
    fake = _PollerTrackingProducer()
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers="redpanda:9092",
            client_id="burst-poller-test",
        ),
        producer=fake,
    )
    event_loop_tid = threading.get_ident()
    envelopes = [
        PubSubEnvelope.create(
            event_type="webhook.ingress",
            payload_bytes=f"payload-{idx}".encode(),
            partition_key=f"pk-{idx}",
        ).unwrap()
        for idx in range(60)
    ]

    try:
        results = await asyncio.gather(
            *(pub.publish("kafka://ingress.webhook.data.sample", env) for env in envelopes)
        )
        assert all(res.is_ok for res in results)
        offsets = {res.unwrap().offset for res in results}
        assert len(offsets) == 60
        # Non-blocking produce runs on event loop thread; ALL poll() calls run on ONE daemon thread
        assert fake.produce_thread_ids == {event_loop_tid}
        assert len(fake.poller_thread_ids) == 1
        assert event_loop_tid not in fake.poller_thread_ids
    finally:
        await pub.close()

    # Verify the single poller thread exited cleanly on close()
    remaining_pollers = [
        t for t in threading.enumerate() if t.name == "kafka-poll-burst-poller-test"
    ]
    assert remaining_pollers == []
    assert fake.flush_calls >= 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_publisher_close_is_idempotent_when_never_started() -> None:
    fake = _PollerTrackingProducer()
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers="redpanda:9092",
            client_id="never-started-test",
        ),
        producer=fake,
    )
    await pub.close()
    await pub.close()
    assert fake.poller_thread_ids == set()
    assert fake.flush_calls == 0


class _HangingDeliveryProducer(_PollerTrackingProducer):
    """Producer fake that enqueues without delivering until flush(), to test cancellation."""

    def poll(self, timeout: float = -1) -> int:
        _ = timeout
        with self._lock:
            self.poller_thread_ids.add(threading.get_ident())
        return 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_publisher_close_drains_cleanly_after_cancelled_publish() -> None:
    fake = _HangingDeliveryProducer()
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers="redpanda:9092",
            client_id="cancel-drain-test",
            request_timeout_ms=5_000,
            delivery_timeout_ms=5_000,
        ),
        producer=fake,
    )
    env = PubSubEnvelope.create(event_type="webhook.ingress", payload_bytes=b"{}").unwrap()

    task = asyncio.create_task(pub.publish("kafka://ingress.webhook.data.sample", env))
    await asyncio.sleep(0.02)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # close() MUST NOT deadlock on _all_drained.wait() after publish cancellation
    await asyncio.wait_for(pub.close(), timeout=2.0)
    assert fake.flush_calls >= 1
