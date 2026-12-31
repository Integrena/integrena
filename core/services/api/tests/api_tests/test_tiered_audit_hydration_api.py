"""Unit tests for tiered payload hydration, STREAM_DIRECT workflow index, and hot/cold replay."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from api.adapters.raw_event_replay_dispatcher import KafkaRawEventReplayDispatcher
from api.routers.workflows._payload_hydration import (
    serialize_and_hydrate_delivery,
    serialize_and_hydrate_raw_event,
)
from audit import RawEventAudit
from audit.stream_archive.bundle_codec import (
    pack_audit_bundle,
    serialize_tap_frame_json,
)
from audit.stream_archive.ports import (
    BundleCodec,
    PayloadReadSource,
    StreamAuditTapFrame,
    format_hot_audit_ref,
)
from audit.stream_archive.reader import TieredAuditPayloadReader
from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from http_api import PiiVisibilityMode
from pubsub import (
    KAFKA_REPLAY_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    InMemoryMessageSeekReader,
    PubSubEnvelope,
)
from replay import RawEventReplayRequest
from storage import StorageLayer
from storage.adapters.filesystem import FileSystemObjectStorage

_T0 = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)


@pytest.mark.asyncio
async def test_hydrate_tiered_lineage_from_hot_kafka_or_cold_igb(tmp_path: Path) -> None:
    """UNMASKED detail hydrates from Hot Kafka on Day 0 and Cold .igb on Day 60+; MASKED skips."""
    storage = FileSystemObjectStorage(tmp_path)
    bus = InMemoryEventBus()
    publisher = InMemoryMessagePublisher(bus, allowed_scheme="kafka")
    await publisher.start()
    seek_reader = InMemoryMessageSeekReader(bus)
    reader = TieredAuditPayloadReader(object_storage=storage, seek_reader=seek_reader)

    in_bytes = json.dumps({"hesJobId": "job-hot-1", "vendor": "zonos"}).encode("utf-8")
    out_bytes = json.dumps({"deviceId": "MTR-100", "status": "SUCCESS"}).encode("utf-8")
    tap_frame = StreamAuditTapFrame(
        trace_id="ig_trc_hot1",
        inbound_bytes=in_bytes,
        outbound_bytes=out_bytes,
    )
    env = PubSubEnvelope.create(
        event_type="platform.audit.payload.v1",
        payload_bytes=serialize_tap_frame_json(tap_frame),
        partition_key="ig_trc_hot1",
        correlation_id="ig_trc_hot1",
        produced_at_utc=_T0,
    ).unwrap()
    pub_rec = (await publisher.publish("kafka://integrena.audit.payloads", env)).unwrap()
    assert pub_rec.partition is not None and pub_rec.offset is not None
    hot_ref = format_hot_audit_ref(
        topic=pub_rec.topic, partition=pub_rec.partition, offset=pub_rec.offset
    )

    raw_hot = RawEventAudit.received(
        source_system="zonos",
        event_type="energy.profile_read.callback.kafka",
        payload_sha256=hashlib.sha256(in_bytes).hexdigest(),
        payload_bytes=len(in_bytes),
        received_at_utc=_T0,
        trace_id="ig_trc_hot1",
        payload_hot_ref=hot_ref,
        source_stream_ref="kafka://hes.profile.callbacks/0@7",
    ).unwrap()
    dlv_hot = DeliveryLedgerEntry.delivered_direct(
        idempotency_key="pr:b1:t1:terminal",
        target_system="oracle_mdm",
        transport=DeliveryTransport.KAFKA,
        payload_sha256=hashlib.sha256(out_bytes).hexdigest(),
        record_count=1,
        delivered_at_utc=_T0,
        trace_id="ig_trc_hot1",
        payload_hot_ref=hot_ref,
    ).unwrap()

    # Day 0: UNMASKED hydrates both inbound & outbound from live Kafka seek
    in_dto = await serialize_and_hydrate_raw_event(
        raw_hot, visibility_mode=PiiVisibilityMode.UNMASKED, tiered_reader=reader
    )
    out_dto = await serialize_and_hydrate_delivery(
        dlv_hot, visibility_mode=PiiVisibilityMode.UNMASKED, tiered_reader=reader
    )
    assert in_dto.payload_read_source == PayloadReadSource.HOT_KAFKA_SEEK.value
    assert in_dto.request_payload_json == {"hesJobId": "job-hot-1", "vendor": "zonos"}
    assert in_dto.source_stream_ref == "kafka://hes.profile.callbacks/0@7"
    assert out_dto.payload_read_source == PayloadReadSource.HOT_KAFKA_SEEK.value
    assert out_dto.request_payload_json == {"deviceId": "MTR-100", "status": "SUCCESS"}

    # MASKED mode never hydrates payloads
    masked_dto = await serialize_and_hydrate_raw_event(
        raw_hot, visibility_mode=PiiVisibilityMode.MASKED, tiered_reader=reader
    )
    assert masked_dto.request_payload_json is None
    assert masked_dto.payload_read_source is None

    # Day 60+: packed .igb cold bundle takes precedence via O(1) range read
    packed = pack_audit_bundle((tap_frame,), codec=BundleCodec.ZLIB)
    bundle_uri = (
        await storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="audit-bundles",
            batch_id="b1",
            data=packed.bundle_bytes,
            extension="igb",
            content_type="application/octet-stream",
            partition_date_utc=_T0,
        )
    ).unwrap()
    span = packed.entries[0]
    raw_cold = RawEventAudit.received(
        source_system="zonos",
        event_type="energy.profile_read.callback.kafka",
        payload_sha256=hashlib.sha256(in_bytes).hexdigest(),
        payload_bytes=len(in_bytes),
        received_at_utc=_T0,
        trace_id="ig_trc_hot1",
        bronze_uri=bundle_uri,
        bronze_byte_offset=span.byte_offset,
        bronze_byte_length=span.byte_length,
        bronze_codec=span.codec.value,
        bronze_frame_sha256=span.frame_sha256,
    ).unwrap()
    cold_dto = await serialize_and_hydrate_raw_event(
        raw_cold, visibility_mode=PiiVisibilityMode.UNMASKED, tiered_reader=reader
    )
    assert cold_dto.payload_read_source == PayloadReadSource.COLD_OBJECT_RANGE.value
    assert cold_dto.request_payload_json == {"hesJobId": "job-hot-1", "vendor": "zonos"}


@pytest.mark.asyncio
async def test_replay_dispatcher_hydrates_tiered_refs_routes_source_stream(
    tmp_path: Path,
) -> None:
    """Replay dispatcher loads Day-0 hot_ref & Day-60 .igb cold_ref and routes to source topic."""
    storage = FileSystemObjectStorage(tmp_path)
    bus = InMemoryEventBus()
    publisher = InMemoryMessagePublisher(bus, allowed_scheme="kafka")
    await publisher.start()
    seek_reader = InMemoryMessageSeekReader(bus)
    reader = TieredAuditPayloadReader(object_storage=storage, seek_reader=seek_reader)
    dispatcher = KafkaRawEventReplayDispatcher(
        publisher=publisher,
        object_storage=storage,
        tiered_payload_reader=reader,
        clock=lambda: _T0,
    )

    raw_payload = json.dumps({"hesJobId": "job-r1", "vendor": "zonos", "status": "SUCCESS"}).encode(
        "utf-8"
    )
    tap_frame = StreamAuditTapFrame(trace_id="ig_trc_orig", inbound_bytes=raw_payload)
    env = PubSubEnvelope.create(
        event_type="platform.audit.payload.v1",
        payload_bytes=serialize_tap_frame_json(tap_frame),
        partition_key="ig_trc_orig",
        correlation_id="ig_trc_orig",
        produced_at_utc=_T0,
    ).unwrap()
    pub_rec = (await publisher.publish("kafka://integrena.audit.payloads", env)).unwrap()
    assert pub_rec.partition is not None and pub_rec.offset is not None
    hot_ref = format_hot_audit_ref(
        topic=pub_rec.topic, partition=pub_rec.partition, offset=pub_rec.offset
    )

    # 1. Day-0 Replay from hot_ref
    rec_hot = (
        await dispatcher.replay_raw_event(
            RawEventReplayRequest(
                raw_event_id="ig_raw_1",
                source_system="zonos",
                event_type="energy.profile_read.callback.kafka",
                new_trace_id="ig_trc_replay_hot",
                parent_trace_id="ig_trc_orig",
                actor="ops@utility.test",
                reason="MDM consumer outage replay",
                payload_hot_ref=hot_ref,
                source_stream_ref="kafka://hes.profile.callbacks/0@12",
                replay_id="ig_rpl_1",
            )
        )
    ).unwrap()
    assert rec_hot.destination.startswith("hes.profile.callbacks:")

    # 2. Day-60+ Replay from .igb cold bundle with operator payload_override
    packed = pack_audit_bundle((tap_frame,), codec=BundleCodec.ZLIB)
    bundle_uri = (
        await storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="audit-bundles",
            batch_id="b2",
            data=packed.bundle_bytes,
            extension="igb",
            content_type="application/octet-stream",
            partition_date_utc=_T0,
        )
    ).unwrap()
    span = packed.entries[0]
    rec_cold = (
        await dispatcher.replay_raw_event(
            RawEventReplayRequest(
                raw_event_id="ig_raw_2",
                source_system="zonos",
                event_type="energy.profile_read.callback.kafka",
                new_trace_id="ig_trc_replay_cold",
                parent_trace_id="ig_trc_orig",
                actor="ops@utility.test",
                reason="60-day cold replay with patch",
                bronze_uri=bundle_uri,
                bronze_byte_offset=span.byte_offset,
                bronze_byte_length=span.byte_length,
                bronze_codec=span.codec.value,
                bronze_frame_sha256=span.frame_sha256,
                source_stream_ref="kafka://hes.profile.callbacks/0@12",
                payload_override={"status": "PATCHED"},
                replay_id="ig_rpl_2",
            )
        )
    ).unwrap()
    assert rec_cold.destination.startswith("hes.profile.callbacks:")

    _, hot_part, hot_off = rec_hot.destination.split(":")
    _, cold_part, cold_off = rec_cold.destination.split(":")
    msg_hot = (
        await seek_reader.read_at_offset(
            topic="hes.profile.callbacks", partition=int(hot_part), offset=int(hot_off)
        )
    ).unwrap()
    msg_cold = (
        await seek_reader.read_at_offset(
            topic="hes.profile.callbacks", partition=int(cold_part), offset=int(cold_off)
        )
    ).unwrap()
    assert json.loads(msg_hot.payload_bytes.decode("utf-8"))["status"] == "SUCCESS"
    assert msg_hot.headers[KAFKA_REPLAY_ID_HEADER] == "ig_rpl_1"
    assert msg_hot.headers[KAFKA_TRACE_ID_HEADER] == "ig_trc_replay_hot"
    assert json.loads(msg_cold.payload_bytes.decode("utf-8"))["status"] == "PATCHED"
    assert msg_cold.headers[KAFKA_REPLAY_ID_HEADER] == "ig_rpl_2"
    assert msg_cold.headers[KAFKA_TRACE_ID_HEADER] == "ig_trc_replay_cold"
