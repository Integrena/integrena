"""Layer-1 pure unit tests for KafkaBrokerTopicInspector validation and PII scrubbing."""

from __future__ import annotations

import pytest

from pubsub import (
    KafkaBrokerTopicInspector,
    is_internal_broker_topic,
    sanitize_message_preview,
)


@pytest.mark.unit
def test_is_internal_broker_topic_hides_system_topics() -> None:
    assert is_internal_broker_topic("__consumer_offsets") is True
    assert is_internal_broker_topic("_schemas") is True
    assert is_internal_broker_topic("_confluent-metrics") is True
    assert is_internal_broker_topic("energy.outages.realtime") is False


@pytest.mark.unit
def test_sanitize_message_preview_scrubs_secrets() -> None:
    raw = b'{"authorization": "Bearer super-secret-jwt-token-12345", "meter": "MTR-1"}'
    scrubbed = sanitize_message_preview(raw)
    assert "super-secret-jwt-token-12345" not in scrubbed
    assert "MTR-1" in scrubbed


@pytest.mark.unit
def test_sanitize_message_preview_bounds_oversized_payload() -> None:
    oversized = b"x" * 6000
    bounded = sanitize_message_preview(oversized, max_bytes=128)
    assert "[truncated 6000 bytes]" in bounded
    assert len(bounded) < 200


@pytest.mark.unit
async def test_kafka_topic_inspector_rejects_invalid_inputs_before_connecting() -> None:
    inspector = KafkaBrokerTopicInspector(timeout_seconds=1.0)

    empty_brokers = await inspector.inspect(bootstrap_servers="   ")
    assert empty_brokers.is_err
    assert empty_brokers.unwrap_err().code == "INVALID_BROKER_ENDPOINTS"

    over_limit = await inspector.inspect(
        bootstrap_servers="localhost:9092",
        peek_topic="energy.outages.realtime",
        peek_limit=6,
    )
    assert over_limit.is_err
    assert over_limit.unwrap_err().code == "INVALID_PEEK_LIMIT"

    missing_topic = await inspector.inspect(
        bootstrap_servers="localhost:9092",
        peek_topic=None,
        peek_limit=2,
    )
    assert missing_topic.is_err
    assert missing_topic.unwrap_err().code == "PEEK_TOPIC_REQUIRED"

    internal_topic = await inspector.inspect(
        bootstrap_servers="localhost:9092",
        peek_topic="__consumer_offsets",
        peek_limit=1,
    )
    assert internal_topic.is_err
    assert internal_topic.unwrap_err().code == "INTERNAL_TOPIC_FORBIDDEN"
