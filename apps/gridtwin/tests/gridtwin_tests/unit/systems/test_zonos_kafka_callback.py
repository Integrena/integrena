"""Unit tests for ZONOS HES async Kafka callback scheduling and delivery paths."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.domain.models import ProfileCommandDestination
from gridtwin.systems.hes.zonos._async_callback import (
    DEFAULT_KAFKA_EXTERNAL_HES_TOPIC,
    DEFAULT_KAFKA_INTEGRENA_TOPIC,
    ZonosAsyncCallbackMode,
    ZonosAsyncCallbackScheduler,
    ZonosAsyncProfileConfig,
    ZonosCallbackTransport,
    resolve_callback_event_name,
)

_FIXED_NOW = datetime(2026, 12, 31, 10, 30, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_integrena_callback_publishes_payload_to_default_topic() -> None:
    sent: list[tuple[str, str, str, bytes, str]] = []

    async def _fake_kafka_sender(
        bootstrap: str,
        topic: str,
        key: str,
        payload_bytes: bytes,
        event_name: str,
        now_utc: datetime,
    ) -> str:
        _ = now_utc
        sent.append((bootstrap, topic, key, payload_bytes, event_name))
        return f"kafka://{topic}/0@11"

    scheduler = ZonosAsyncCallbackScheduler(kafka_sender=_fake_kafka_sender)
    cfg = ZonosAsyncProfileConfig(
        mode=ZonosAsyncCallbackMode.NORMAL,
        transport=ZonosCallbackTransport.KAFKA_INTEGRENA,
        kafka_bootstrap_servers="127.0.0.1:19092",
        delay_seconds=0.0,
    )
    task = scheduler.schedule(
        config=cfg,
        hes_job_id="zonos-job-1",
        profile_obis_canonical="1.0.99.1.0.255",
        captures=[{"obis": "1.0.1.8.0.255", "value": 12.5}],
        destination=ProfileCommandDestination.HESDB,
        clock=lambda: _FIXED_NOW,
    )
    assert task is not None
    await task

    assert len(sent) == 1
    bootstrap, topic, key, payload_bytes, event_name = sent[0]
    assert bootstrap == "127.0.0.1:19092"
    assert topic == DEFAULT_KAFKA_INTEGRENA_TOPIC
    assert key == "zonos-job-1"
    assert b"zonos-job-1" in payload_bytes
    assert event_name == resolve_callback_event_name(
        "1.0.99.1.0.255", destination=ProfileCommandDestination.HESDB
    )
    records = scheduler.deliveries.snapshot()
    assert len(records) == 1
    assert records[0].http_status == 200
    assert records[0].target_url == f"kafka://{DEFAULT_KAFKA_INTEGRENA_TOPIC}/0@11"
    assert records[0].transport is ZonosCallbackTransport.KAFKA_INTEGRENA


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_external_hes_duplicate_mode_delivers_twice() -> None:
    topics_seen: list[str] = []

    async def _fake_kafka_sender(
        bootstrap: str,
        topic: str,
        key: str,
        payload_bytes: bytes,
        event_name: str,
        now_utc: datetime,
    ) -> str:
        _ = (bootstrap, key, payload_bytes, event_name, now_utc)
        topics_seen.append(topic)
        return f"kafka://{topic}/0@{len(topics_seen)}"

    scheduler = ZonosAsyncCallbackScheduler(kafka_sender=_fake_kafka_sender)
    cfg = ZonosAsyncProfileConfig(
        mode=ZonosAsyncCallbackMode.DUPLICATE,
        transport=ZonosCallbackTransport.KAFKA_EXTERNAL_HES,
        kafka_bootstrap_servers="127.0.0.1:19092",
        delay_seconds=0.0,
    )
    task = scheduler.schedule(
        config=cfg,
        hes_job_id="zonos-job-dup",
        profile_obis_canonical="1.0.99.2.0.255",
        captures=[],
        clock=lambda: _FIXED_NOW,
    )
    assert task is not None
    await task

    assert topics_seen == [DEFAULT_KAFKA_EXTERNAL_HES_TOPIC, DEFAULT_KAFKA_EXTERNAL_HES_TOPIC]
    records = scheduler.deliveries.snapshot()
    assert [r.attempt_number for r in records] == [1, 2]
    assert all(r.transport is ZonosCallbackTransport.KAFKA_EXTERNAL_HES for r in records)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_callback_records_error_when_sender_raises() -> None:
    async def _failing_kafka_sender(
        bootstrap: str,
        topic: str,
        key: str,
        payload_bytes: bytes,
        event_name: str,
        now_utc: datetime,
    ) -> str:
        _ = (bootstrap, topic, key, payload_bytes, event_name, now_utc)
        raise OSError("broker unreachable")

    scheduler = ZonosAsyncCallbackScheduler(kafka_sender=_failing_kafka_sender)
    cfg = ZonosAsyncProfileConfig(
        mode=ZonosAsyncCallbackMode.ERROR_CALLBACK,
        transport=ZonosCallbackTransport.KAFKA_INTEGRENA,
        kafka_bootstrap_servers="127.0.0.1:19092",
        kafka_topic="custom.hes.topic",
        delay_seconds=0.0,
    )
    task = scheduler.schedule(
        config=cfg,
        hes_job_id="zonos-job-err",
        profile_obis_canonical="0.0.98.1.0.255",
        captures=[],
        clock=lambda: _FIXED_NOW,
    )
    assert task is not None
    await task

    records = scheduler.deliveries.snapshot()
    assert len(records) == 1
    assert records[0].http_status is None
    assert records[0].error_detail is not None
    assert "broker unreachable" in records[0].error_detail
    assert records[0].target_url == "kafka://127.0.0.1:19092/custom.hes.topic"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_callback_skips_when_bootstrap_blank_or_cancels_pending() -> None:
    scheduler = ZonosAsyncCallbackScheduler()
    blank_cfg = ZonosAsyncProfileConfig(
        mode=ZonosAsyncCallbackMode.POISON_JSON,
        transport=ZonosCallbackTransport.KAFKA_INTEGRENA,
        kafka_bootstrap_servers="   ",
        delay_seconds=0.0,
    )
    assert (
        scheduler.schedule(
            config=blank_cfg,
            hes_job_id="zonos-job-blank",
            profile_obis_canonical="1.0.94.91.0.255",
            captures=[],
        )
        is None
    )

    delayed_cfg = ZonosAsyncProfileConfig(
        mode=ZonosAsyncCallbackMode.POISON_JSON,
        transport=ZonosCallbackTransport.KAFKA_INTEGRENA,
        kafka_bootstrap_servers="127.0.0.1:19092",
        delay_seconds=10.0,
    )
    pending_task = scheduler.schedule(
        config=delayed_cfg,
        hes_job_id="zonos-job-cancel",
        profile_obis_canonical="1.0.94.91.0.255",
        captures=[],
    )
    assert pending_task is not None
    await scheduler.cancel_pending()
    assert pending_task.cancelled()
