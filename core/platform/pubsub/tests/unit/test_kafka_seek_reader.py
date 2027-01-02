"""Unit tests for MessageSeekReaderPort, audit_payloads_topic_for, and max_batch_bytes caps."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest
from confluent_kafka import TopicPartition

from pubsub import (
    AUDIT_PAYLOADS_TOPIC,
    BatchDisposition,
    InMemoryBatchConsumer,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    InMemoryMessageSeekReader,
    KafkaBatchConsumer,
    KafkaConsumerConfig,
    KafkaOffsetSeekReader,
    PubSubEnvelope,
    ReceivedMessage,
    audit_payloads_topic_for,
)


class _FakeRawKafkaMsg:
    def __init__(self, *, topic: str, partition: int, offset: int, payload: bytes) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._payload = payload

    def error(self) -> object:
        return None

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return b"k1"

    def value(self) -> bytes:
        return self._payload

    def headers(self) -> list[tuple[str, bytes]]:
        return [("x-event-id", b"evt-1")]

    def timestamp(self) -> tuple[int, int]:
        return (1, int(datetime(2026, 12, 31, tzinfo=UTC).timestamp() * 1000))


class _FakeSeekConsumer:
    def __init__(
        self,
        *,
        low: int = 0,
        high: int = 10,
        messages: list[_FakeRawKafkaMsg] | None = None,
    ) -> None:
        self._low = low
        self._high = high
        self._messages = list(messages or [])
        self.closed = False
        self.assigned: list[TopicPartition] = []

    def get_watermark_offsets(
        self, tp: TopicPartition, timeout: float = 1.0, cached: bool = False
    ) -> tuple[int, int]:
        _ = (tp, timeout, cached)
        return (self._low, self._high)

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assigned.extend(partitions)

    def poll(self, timeout: float = 0.25) -> _FakeRawKafkaMsg | None:
        _ = timeout
        return self._messages.pop(0) if self._messages else None

    def close(self) -> None:
        self.closed = True


class _FakeBatchLibrdkafkaConsumer:
    def __init__(self, messages: list[_FakeRawKafkaMsg]) -> None:
        self._messages = list(messages)
        self.committed: list[TopicPartition] = []
        self.sought: list[TopicPartition] = []

    def subscribe(self, topics: list[str], **kwargs: object) -> None:
        _ = (topics, kwargs)

    def consume(self, num_messages: int, timeout: float) -> list[_FakeRawKafkaMsg]:
        _ = timeout
        take = self._messages[:num_messages]
        del self._messages[:num_messages]
        return take

    def commit(self, *, offsets: list[TopicPartition], asynchronous: bool = False) -> None:
        _ = asynchronous
        self.committed.extend(offsets)

    def seek(self, partition: TopicPartition) -> None:
        self.sought.append(partition)

    def close(self) -> None:
        return None


@pytest.mark.unit
def test_audit_payloads_topic_for_derives_scoped_topics() -> None:
    assert audit_payloads_topic_for(None) == AUDIT_PAYLOADS_TOPIC
    assert audit_payloads_topic_for("platform") == AUDIT_PAYLOADS_TOPIC
    assert audit_payloads_topic_for("gridops") == f"{AUDIT_PAYLOADS_TOPIC}.gridops"
    with pytest.raises(ValueError, match="Invalid app_slug"):
        audit_payloads_topic_for("../bad")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_in_memory_seek_reader_with_max_batch_bytes() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    await pub.start()
    receipts = []
    for idx in range(4):
        env = PubSubEnvelope.create(
            event_type="audit.frame",
            payload_bytes=(f"payload-{idx}-" + ("x" * 40)).encode("utf-8"),
            partition_key="same-key",
        ).unwrap()
        receipts.append((await pub.publish("memory://test.topic", env)).unwrap())

    reader = InMemoryMessageSeekReader(bus)
    hit = await reader.read_at_offset(
        topic="test.topic",
        partition=receipts[2].partition or 0,
        offset=receipts[2].offset or 0,
    )
    assert hit.is_ok
    assert hit.unwrap().payload_bytes.startswith(b"payload-2-")

    miss = await reader.read_at_offset(topic="test.topic", partition=0, offset=99)
    assert miss.is_err
    assert miss.unwrap_err().code == "KAFKA_OFFSET_EXPIRED"

    seen_batches: list[int] = []

    async def _handler(batch: Sequence[ReceivedMessage]) -> BatchDisposition:
        seen_batches.append(len(batch))
        return BatchDisposition.ack_all()

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri="memory://test.topic",
        group_id="g1",
        handler=_handler,
        max_batch_size=100,
        max_batch_bytes=110,  # fits 2 messages (~50B each), defers remaining 2
    )
    await consumer.start()
    res1 = await consumer.consume_once()
    res2 = await consumer.consume_once()
    assert res1.is_ok and res1.unwrap() == 2
    assert res2.is_ok and res2.unwrap() == 2
    assert seen_batches == [2, 2]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_offset_seek_reader_handles_hit_expired_compacted() -> None:
    hit_consumer = _FakeSeekConsumer(
        low=0,
        high=10,
        messages=[
            _FakeRawKafkaMsg(
                topic="integrena.audit.payloads", partition=1, offset=4, payload=b'{"ok":1}'
            )
        ],
    )
    reader = KafkaOffsetSeekReader(
        bootstrap_servers="localhost:9092",
        consumer_factory=lambda _cfg: hit_consumer,  # type: ignore[arg-type, return-value]
    )
    res = await reader.read_at_offset(topic="integrena.audit.payloads", partition=1, offset=4)
    assert res.is_ok
    assert res.unwrap().payload_bytes == b'{"ok":1}'
    assert hit_consumer.closed is True

    expired_consumer = _FakeSeekConsumer(low=5, high=10)
    expired_reader = KafkaOffsetSeekReader(
        bootstrap_servers="localhost:9092",
        consumer_factory=lambda _cfg: expired_consumer,  # type: ignore[arg-type, return-value]
    )
    exp = await expired_reader.read_at_offset(
        topic="integrena.audit.payloads", partition=1, offset=2
    )
    assert exp.is_err
    assert exp.unwrap_err().code == "KAFKA_OFFSET_EXPIRED"
    assert expired_consumer.closed is True

    compacted_consumer = _FakeSeekConsumer(
        low=0,
        high=10,
        messages=[
            _FakeRawKafkaMsg(
                topic="integrena.audit.payloads", partition=1, offset=6, payload=b"later"
            )
        ],
    )
    compacted_reader = KafkaOffsetSeekReader(
        bootstrap_servers="localhost:9092",
        consumer_factory=lambda _cfg: compacted_consumer,  # type: ignore[arg-type, return-value]
    )
    comp = await compacted_reader.read_at_offset(
        topic="integrena.audit.payloads", partition=1, offset=4
    )
    assert comp.is_err
    assert comp.unwrap_err().code == "KAFKA_OFFSET_EXPIRED"
    assert compacted_consumer.closed is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_batch_consumer_enforces_max_batch_bytes_rewind() -> None:
    msgs = [
        _FakeRawKafkaMsg(
            topic="hes.profile_read.responses", partition=0, offset=i, payload=b"x" * 60
        )
        for i in range(4)
    ]
    fake = _FakeBatchLibrdkafkaConsumer(msgs)
    handled: list[int] = []

    async def _handler(batch: Sequence[ReceivedMessage]) -> BatchDisposition:
        handled.append(len(batch))
        return BatchDisposition.ack_all()

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(
            bootstrap_servers="localhost:9092",
            group_id="g1",
            max_batch_size=100,
            max_batch_bytes=125,  # keeps 2 messages (120B), defers offsets 2..3
        ),
        source_uri="kafka://hes.profile_read.responses",
        handler=_handler,
        consumer=fake,  # type: ignore[arg-type]
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_ok
    assert res.unwrap() == 2
    assert handled == [2]
    assert [(tp.partition, tp.offset) for tp in fake.committed] == [(0, 2)]
    assert [(tp.partition, tp.offset) for tp in fake.sought] == [(0, 2)]
