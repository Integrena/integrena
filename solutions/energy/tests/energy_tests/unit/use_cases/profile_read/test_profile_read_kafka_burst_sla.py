"""Scale SLA and fault-injection tests for Profile Read Kafka DIRECT_INGEST callbacks."""

from __future__ import annotations

import resource
import time
from pathlib import Path
from typing import cast

import pytest

from audit.stream_archive.archiver import StreamAuditArchiverHandler
from audit.stream_archive.ports import PayloadReadSource
from audit.stream_archive.reader import TieredAuditPayloadReader
from audit.stream_archive.tap import KafkaStreamAuditTap
from connections import ConnectionProtocol, ConnectionSpec
from energy.domain.models import (
    EnergyConnectionCategory,
    MeterAssetRepositoryPort,
    ProfileReadRepositoryPort,
)
from energy.use_cases.profile_read.stream_handler import ProfileReadKafkaCallbackHandler
from energy.use_cases.profile_read.wiring import build_callback_mappers
from pubsub import (
    ConsumerVerdict,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    InMemoryMessageSeekReader,
)
from runtime.worker import RuntimeContext
from storage.adapters.filesystem import FileSystemObjectStorage
from storage.ports import ObjectStoragePort

from ._fakes_kafka_burst import (
    _T0,
    _build_ctx,
    _ChaosMdmPublisher,
    _FastBulkStore,
    _FaultyStorageWrapper,
    _make_kafka_msg,
)


@pytest.mark.asyncio
async def test_10k_callback_burst_scale_sla_rustfs_packing(tmp_path: Path) -> None:
    """10,000 callbacks drain < 5s, RSS < 2GB, <= 2 .igb RustFS bundles, O(1) cold read < 150ms."""
    total = 10_000
    store = _FastBulkStore(total)
    bus = InMemoryEventBus(num_partitions=1)
    tap_pub = InMemoryMessagePublisher(bus, allowed_scheme="kafka")
    await tap_pub.start()
    mdm_pub = _ChaosMdmPublisher()
    storage = _FaultyStorageWrapper(FileSystemObjectStorage(tmp_path))
    mdm_conn = ConnectionSpec.create(
        name="MDM Kafka",
        slug="mdm-kafka",
        vendor="oracle_mdm",
        category=EnergyConnectionCategory.MDM.value,
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="mdm-broker:9092",
    ).unwrap()
    ctx = _build_ctx(
        conn=mdm_conn,
        store=store,
        mdm_pub=mdm_pub,
        tap=KafkaStreamAuditTap(publisher=tap_pub, clock=lambda: _T0),
    )
    handler = ProfileReadKafkaCallbackHandler(
        ctx=cast(RuntimeContext, ctx),
        profile_repo=cast(ProfileReadRepositoryPort, store),
        meter_asset_repo=cast(MeterAssetRepositoryPort, store),
        obis_catalog_repo=None,
        callback_mappers=build_callback_mappers(),
    )
    msgs = [_make_kafka_msg(i) for i in range(total)]
    t0 = time.perf_counter()
    for start in range(0, total, 2_000):
        disp = await handler.handle_batch(msgs[start : start + 2_000])
        assert disp.default_verdict is ConsumerVerdict.ACK and not disp.overrides
    drain_s = time.perf_counter() - t0
    assert drain_s < 5.0 and store.terminal_updates == total and len(mdm_pub.published) == total
    assert storage.put_count == 0

    seek = InMemoryMessageSeekReader(bus)
    tapped = [
        (
            await seek.read_at_offset(topic="integrena.audit.payloads", partition=0, offset=i)
        ).unwrap()
        for i in range(total)
    ]
    archiver = StreamAuditArchiverHandler(
        object_storage=cast(ObjectStoragePort, storage),
        backfill_targets=(store,),
        clock=lambda: _T0,
    )
    for start in range(0, total, 5_000):
        assert (
            await archiver.handle_batch(tapped[start : start + 5_000])
        ).default_verdict is ConsumerVerdict.ACK
    assert storage.put_count <= 2 and len(store.cold_backfills) == total

    uri, off, length, codec, sha = next(iter(store.cold_backfills.values()))
    reader = TieredAuditPayloadReader(
        object_storage=cast(ObjectStoragePort, storage), seek_reader=seek
    )
    t_r0 = time.perf_counter()
    cold_res = (
        await reader.read_inbound_payload(
            inline_json=None,
            bronze_uri=uri,
            bronze_byte_offset=off,
            bronze_byte_length=length,
            bronze_codec=codec,
            bronze_frame_sha256=sha,
            payload_hot_ref=None,
        )
    ).unwrap()
    read_ms = (time.perf_counter() - t_r0) * 1000.0
    rss_raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_mb = rss_raw / (1024 * 1024) if rss_raw > 10_000_000 else rss_raw / 1024
    assert cold_res.read_source is PayloadReadSource.COLD_OBJECT_RANGE
    assert read_ms < 150.0 and rss_mb < 2048.0


@pytest.mark.asyncio
async def test_chaos_rustfs_down_mdm_kafka_down_dual_topology(tmp_path: Path) -> None:
    """Break-Every-Tool chaos: RustFS down (0 hot impact) + MDM down (NACK/0 loss) + Scenario 2."""
    store = _FastBulkStore(4)
    bus = InMemoryEventBus(num_partitions=1)
    tap_pub = InMemoryMessagePublisher(bus, allowed_scheme="kafka")
    await tap_pub.start()
    mdm_pub = _ChaosMdmPublisher()
    storage = _FaultyStorageWrapper(FileSystemObjectStorage(tmp_path))
    seek = InMemoryMessageSeekReader(bus)
    ctx = _build_ctx(
        conn=None,
        store=store,
        mdm_pub=mdm_pub,
        tap=KafkaStreamAuditTap(publisher=tap_pub, clock=lambda: _T0),
    )
    handler = ProfileReadKafkaCallbackHandler(
        ctx=cast(RuntimeContext, ctx),
        profile_repo=cast(ProfileReadRepositoryPort, store),
        meter_asset_repo=cast(MeterAssetRepositoryPort, store),
        obis_catalog_repo=None,
        callback_mappers=build_callback_mappers(),
    )
    archiver = StreamAuditArchiverHandler(
        object_storage=cast(ObjectStoragePort, storage),
        backfill_targets=(store,),
        clock=lambda: _T0,
    )

    # Chaos 1: RustFS DOWN during Scenario 2 (HES external Kafka -> Integrena Kafka)
    storage.is_down = True
    assert (
        await handler.handle_batch((_make_kafka_msg(0, topic="hes.external.profile.callbacks"),))
    ).default_verdict is ConsumerVerdict.ACK
    assert mdm_pub.published[-1][2] == "integrena-internal"
    tapped0 = (
        await seek.read_at_offset(topic="integrena.audit.payloads", partition=0, offset=0)
    ).unwrap()
    assert (await archiver.handle_batch((tapped0,))).default_verdict is ConsumerVerdict.NACK
    raw0 = next(iter(store.raw_events.values()))
    reader = TieredAuditPayloadReader(
        object_storage=cast(ObjectStoragePort, storage), seek_reader=seek
    )
    hot_res = (
        await reader.read_inbound_payload(
            inline_json=None,
            bronze_uri=None,
            bronze_byte_offset=None,
            bronze_byte_length=None,
            bronze_codec=None,
            bronze_frame_sha256=None,
            payload_hot_ref=raw0.payload_hot_ref,
        )
    ).unwrap()
    assert hot_res.read_source is PayloadReadSource.HOT_KAFKA_SEEK
    assert isinstance(hot_res.payload_json, dict) and hot_res.payload_json["hesJobId"] == "job-0"
    storage.is_down = False
    assert (await archiver.handle_batch((tapped0,))).default_verdict is ConsumerVerdict.ACK
    assert raw0.payload_hot_ref in store.cold_backfills

    # Chaos 2: Outbound MDM Kafka DOWN -> NACK + zero lost offsets -> restore -> exact delivery
    mdm_pub.is_down = True
    msg1 = _make_kafka_msg(1, topic="hes.profile.callbacks")
    assert (await handler.handle_batch((msg1,))).default_verdict is ConsumerVerdict.NACK
    mdm_pub.is_down = False
    assert (await handler.handle_batch((msg1,))).default_verdict is ConsumerVerdict.ACK
    assert len(mdm_pub.published) == 2
