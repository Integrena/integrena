"""Unit tests for .igb packed bundle codec, Kafka audit tap, tiered payload reader, and archiver."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from audit.stream_archive.archiver import StreamAuditArchiverHandler
from audit.stream_archive.bundle_codec import decode_bundle_slice, pack_audit_bundle
from audit.stream_archive.ports import (
    BundleCodec,
    ColdBundleAttachment,
    PayloadReadSource,
    StreamAuditTapFrame,
    format_hot_audit_ref,
    parse_hot_audit_ref,
)
from audit.stream_archive.reader import TieredAuditPayloadReader
from audit.stream_archive.tap import KafkaStreamAuditTap
from pubsub import (
    ConsumerVerdict,
    InMemoryBatchConsumer,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    InMemoryMessageSeekReader,
)
from seedwork import DomainError, Result, TransientError
from storage.adapters.filesystem import FileSystemObjectStorage


class _RecordingBackfillRepo:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.attachments: list[ColdBundleAttachment] = []

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]:
        if self.fail:
            return Result.fail(TransientError(code="DB_DOWN", message="Simulated DB outage"))
        self.attachments.extend(attachments)
        return Result.ok(len(attachments))


class _FailingPutStorage:
    async def put_partitioned(self, **kwargs: object) -> Result[str, DomainError]:
        _ = kwargs
        return Result.fail(TransientError(code="RUSTFS_DOWN", message="Simulated RustFS outage"))


@pytest.mark.unit
def test_bundle_codec_roundtrip_tamper_bomb_guard() -> None:
    frames = [
        StreamAuditTapFrame(
            trace_id=f"ig_trc_{i}",
            inbound_bytes=f'{{"hesJobId":"JOB-{i}","raw":{i}}}'.encode(),
            outbound_bytes=f'[{{"deviceId":"MTR-{i}"}}]'.encode(),
            transform_meta={"vendor": "zonos", "registers": "4"},
        )
        for i in range(5)
    ]
    packed = pack_audit_bundle(frames, codec=BundleCodec.ZLIB)
    assert len(packed.entries) == 5

    # O(1) random access decode of frame #3 directly from byte slice
    entry = packed.entries[3]
    slice_bytes = packed.bundle_bytes[entry.byte_offset : entry.byte_offset + entry.byte_length]
    decoded_res = decode_bundle_slice(
        slice_bytes, codec=entry.codec, expected_sha256=entry.frame_sha256
    )
    assert decoded_res.is_ok
    decoded = decoded_res.unwrap()
    assert decoded.trace_id == "ig_trc_3"
    assert decoded.inbound_bytes == b'{"hesJobId":"JOB-3","raw":3}'
    assert decoded.outbound_bytes == b'[{"deviceId":"MTR-3"}]'
    assert decoded.transform_meta["vendor"] == "zonos"

    # SHA-256 tamper detection fails closed
    tampered = bytes([slice_bytes[0] ^ 0xFF]) + slice_bytes[1:]
    tamper_res = decode_bundle_slice(
        tampered, codec=entry.codec, expected_sha256=entry.frame_sha256
    )
    assert tamper_res.is_err
    assert tamper_res.unwrap_err().code == "AUDIT_FRAME_SHA256_MISMATCH"

    # Decompression size limit guard blocks oversized frame
    big_frame = StreamAuditTapFrame(trace_id="ig_trc_big", inbound_bytes=b"A" * 2048)
    big_packed = pack_audit_bundle([big_frame], codec=BundleCodec.ZLIB)
    bomb_res = decode_bundle_slice(
        big_packed.bundle_bytes,
        codec=BundleCodec.ZLIB,
        expected_sha256=big_packed.entries[0].frame_sha256,
        max_decompressed_bytes=512,
    )
    assert bomb_res.is_err
    assert bomb_res.unwrap_err().code == "AUDIT_FRAME_DECOMPRESSION_LIMIT"


@pytest.mark.unit
def test_hot_audit_ref_format_parse_roundtrip() -> None:
    uri = format_hot_audit_ref(topic="integrena.audit.payloads", partition=3, offset=42)
    assert uri == "kafka://integrena.audit.payloads/3@42"
    parsed = parse_hot_audit_ref(uri)
    assert parsed.is_ok
    ref = parsed.unwrap()
    assert (ref.topic, ref.partition, ref.offset) == ("integrena.audit.payloads", 3, 42)
    assert parse_hot_audit_ref("http://bad").is_err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_tap_hot_read_archiver_compaction_cold_byte_range(tmp_path: Path) -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    await pub.start()
    seek_reader = InMemoryMessageSeekReader(bus)
    storage = FileSystemObjectStorage(tmp_path)
    raw_backfill = _RecordingBackfillRepo()
    dlv_backfill = _RecordingBackfillRepo()

    tap = KafkaStreamAuditTap(
        publisher=pub,
        scheme="memory",
        clock=lambda: datetime(2026, 12, 31, 12, 0, tzinfo=UTC),
    )
    frames = [
        StreamAuditTapFrame(
            trace_id=f"ig_trc_live_{i}",
            inbound_bytes=f'{{"hesJobId":"J-{i}"}}'.encode(),
            outbound_bytes=f'[{{"trackingId":"T-{i}"}}]'.encode(),
            transform_meta={"vendor": "zonos"},
        )
        for i in range(3)
    ]
    hot_refs_res = await tap.publish_tap_batch(frames)
    assert hot_refs_res.is_ok
    hot_refs = hot_refs_res.unwrap()
    assert len(hot_refs) == 3

    # 1. Day-0 Live Read via Hot Kafka Seek (BEFORE archiver runs)
    reader = TieredAuditPayloadReader(object_storage=storage, seek_reader=seek_reader)
    hot_in = await reader.read_inbound_payload(
        inline_json=None, bronze_uri=None, payload_hot_ref=hot_refs[1].to_uri()
    )
    assert hot_in.is_ok
    assert hot_in.unwrap().read_source is PayloadReadSource.HOT_KAFKA_SEEK
    assert hot_in.unwrap().payload_bytes == b'{"hesJobId":"J-1"}'

    hot_out = await reader.read_outbound_payload(
        inline_json=None, outbound_payload_uri=None, payload_hot_ref=hot_refs[1].to_uri()
    )
    assert hot_out.is_ok
    assert hot_out.unwrap().read_source is PayloadReadSource.HOT_KAFKA_SEEK
    assert hot_out.unwrap().payload_bytes == b'[{"trackingId":"T-1"}]'

    # 2. Background archiver compacts all 3 frames into ONE .igb bundle in object storage
    archiver = StreamAuditArchiverHandler(
        object_storage=storage,
        backfill_targets=(raw_backfill, dlv_backfill),
        clock=lambda: datetime(2026, 12, 31, 12, 1, tzinfo=UTC),
    )
    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{tap.topic}",
        group_id="audit-archiver",
        handler=archiver.handle_batch,
        max_batch_size=100,
    )
    await consumer.start()
    consumed = await consumer.consume_once()
    assert consumed.is_ok and consumed.unwrap() == 3
    assert archiver.last_outcome is not None
    assert archiver.last_outcome.frame_count == 3
    assert len(raw_backfill.attachments) == 3
    assert len(dlv_backfill.attachments) == 3
    assert all(
        a.cold_ref.bundle_uri == archiver.last_outcome.bundle_uri for a in raw_backfill.attachments
    )

    # 3. Cold Archived Read via O(1) Byte-Range GET returns byte-for-byte identical data
    att = raw_backfill.attachments[1]
    cold_in = await reader.read_inbound_payload(
        inline_json=None,
        bronze_uri=att.cold_ref.bundle_uri,
        bronze_byte_offset=att.cold_ref.byte_offset,
        bronze_byte_length=att.cold_ref.byte_length,
        bronze_codec=att.cold_ref.codec.value,
        bronze_frame_sha256=att.cold_ref.frame_sha256,
        payload_hot_ref=None,  # prove zero Kafka dependency after compaction!
    )
    assert cold_in.is_ok
    assert cold_in.unwrap().read_source is PayloadReadSource.COLD_OBJECT_RANGE
    assert cold_in.unwrap().payload_bytes == hot_in.unwrap().payload_bytes
    assert (
        hashlib.sha256(cold_in.unwrap().payload_bytes).hexdigest()
        == hashlib.sha256(hot_in.unwrap().payload_bytes).hexdigest()
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_archiver_nacks_cleanly_when_object_storage_unavailable() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    await pub.start()
    tap = KafkaStreamAuditTap(publisher=pub, scheme="memory")
    await tap.publish_tap_batch([StreamAuditTapFrame(trace_id="ig_trc_x", inbound_bytes=b"{}")])

    msgs = bus.topic_messages(tap.topic)
    archiver = StreamAuditArchiverHandler(
        object_storage=_FailingPutStorage(),  # type: ignore[arg-type]
        backfill_targets=(),
    )
    disp = await archiver.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.NACK
