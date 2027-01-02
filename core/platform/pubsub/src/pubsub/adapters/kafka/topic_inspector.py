"""Bounded, non-blocking read-only Kafka broker topic & sample message inspector."""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import confluent_kafka
import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from pubsub.adapters.kafka._auth import LibrdkafkaConfigValue, build_librdkafka_security_config
from pubsub.domain import KafkaSecurityConfig
from pubsub.ports import OAuthTokenProviderPort
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, UpstreamFailureError, ValidationError

logger = structlog.get_logger(__name__)

MAX_PEEK_MESSAGES = 5
MAX_PREVIEW_BYTES = 4096
DEFAULT_INSPECT_TIMEOUT_SECONDS = 5.0
MAX_CONCURRENT_BROKER_INSPECTIONS = 4

_INTERNAL_TOPIC_PREFIXES: tuple[str, ...] = ("__", "_schemas", "_confluent")


@dataclass(frozen=True, slots=True)
class KafkaInspectedTopic:
    """Topic metadata discovered from a Kafka-compatible broker."""

    name: str
    partition_count: int
    replication_factor: int | None = None


@dataclass(frozen=True, slots=True)
class KafkaInspectedMessageSample:
    """PII-scrubbed, size-bounded read-only message preview from a broker topic."""

    topic: str
    partition: int
    offset: int
    key: str | None
    payload_preview: str
    timestamp_utc: datetime | None = None
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class KafkaTopicInspectionOutcome:
    """Result of inspecting topics and optionally peeking bounded recent samples."""

    topics: tuple[KafkaInspectedTopic, ...]
    samples: tuple[KafkaInspectedMessageSample, ...] = ()


def is_internal_broker_topic(topic_name: str) -> bool:
    """Return True for broker-internal topics hidden from onboarding inspection."""
    return topic_name.startswith(_INTERNAL_TOPIC_PREFIXES)


def sanitize_message_preview(raw_bytes: bytes | None, *, max_bytes: int = MAX_PREVIEW_BYTES) -> str:
    """Decode bounded message bytes and scrub secrets/PII markers before UI return."""
    if not raw_bytes:
        return ""
    truncated = raw_bytes[:max_bytes]
    decoded = truncated.decode("utf-8", errors="replace")
    scrubbed = scrub_string_value(decoded)
    if len(raw_bytes) > max_bytes:
        return f"{scrubbed}… [truncated {len(raw_bytes)} bytes]"
    return scrubbed


def _validate_inspect_inputs(
    *,
    bootstrap_servers: str,
    peek_topic: str | None,
    peek_limit: int,
) -> Result[tuple[str, str | None, int], DomainError]:
    clean_brokers = bootstrap_servers.strip()
    if not clean_brokers:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_ENDPOINTS",
                message="Kafka bootstrap_servers must be non-empty.",
                remediation_hint="Provide a comma-separated list of host:port broker addresses.",
            )
        )
    if isinstance(peek_limit, bool) or peek_limit < 0 or peek_limit > MAX_PEEK_MESSAGES:
        return Result.fail(
            ValidationError(
                code="INVALID_PEEK_LIMIT",
                message=f"peek_limit must be between 0 and {MAX_PEEK_MESSAGES}.",
                remediation_hint=f"Set peek_limit to an integer between 0 and {MAX_PEEK_MESSAGES}.",
            )
        )
    clean_topic = peek_topic.strip() if peek_topic else None
    if peek_limit > 0 and not clean_topic:
        return Result.fail(
            ValidationError(
                code="PEEK_TOPIC_REQUIRED",
                message="peek_topic is required when peek_limit > 0.",
                remediation_hint="Specify the topic name to sample or set peek_limit to 0.",
            )
        )
    if clean_topic and is_internal_broker_topic(clean_topic):
        return Result.fail(
            ValidationError(
                code="INTERNAL_TOPIC_FORBIDDEN",
                message=f"Internal broker topic '{clean_topic}' cannot be sampled.",
                remediation_hint="Select a non-internal application topic.",
            )
        )
    return Result.ok((clean_brokers, clean_topic, peek_limit))


def _remaining_budget(deadline: float) -> float:
    """Return remaining seconds before ``deadline`` expires (floored at 0.0)."""
    return max(0.0, deadline - time.monotonic())


def _scrubbed_inspector_error_cb(err: KafkaError) -> None:
    """Route librdkafka C-level errors through structlog with secret scrubbing."""
    logger.warning(
        "librdkafka_topic_inspector_error",
        code=err.code(),
        fatal=err.fatal(),
        error=scrub_string_value(str(err)),
    )


def _sync_list_and_peek(
    *,
    base_cfg: dict[str, LibrdkafkaConfigValue],
    peek_topic: str | None,
    peek_limit: int,
    timeout_seconds: float,
) -> KafkaTopicInspectionOutcome:
    deadline = time.monotonic() + timeout_seconds
    consumer_cfg: dict[str, LibrdkafkaConfigValue] = {
        **base_cfg,
        "group.id": f"integrena-inspect-{uuid.uuid4().hex[:12]}",
        "enable.auto.commit": False,
        "auto.offset.reset": "latest",
        "error_cb": _scrubbed_inspector_error_cb,
    }
    consumer = Consumer(consumer_cfg)
    try:
        metadata = consumer.list_topics(timeout=max(0.1, _remaining_budget(deadline)))
        topics: list[KafkaInspectedTopic] = []
        partition_ids_by_topic: dict[str, list[int]] = {}
        for topic_name, topic_meta in sorted(metadata.topics.items()):
            if topic_meta.error is not None or is_internal_broker_topic(topic_name):
                continue
            part_ids = sorted(topic_meta.partitions.keys())
            partition_ids_by_topic[topic_name] = part_ids
            rep_factor: int | None = None
            if part_ids:
                first_part = topic_meta.partitions[part_ids[0]]
                rep_factor = len(first_part.replicas) if first_part.replicas is not None else None
            topics.append(
                KafkaInspectedTopic(
                    name=topic_name,
                    partition_count=len(part_ids),
                    replication_factor=rep_factor,
                )
            )

        samples: list[KafkaInspectedMessageSample] = []
        if peek_topic is not None and peek_limit > 0 and peek_topic in partition_ids_by_topic:
            part_ids = partition_ids_by_topic[peek_topic]
            assignments: list[TopicPartition] = []
            remaining = peek_limit
            for pid in part_ids:
                budget = _remaining_budget(deadline)
                if remaining <= 0 or budget <= 0.05:
                    break
                tp = TopicPartition(peek_topic, pid)
                low, high = consumer.get_watermark_offsets(
                    tp, timeout=min(budget, timeout_seconds), cached=False
                )
                if high > low:
                    start_offset = max(low, high - remaining)
                    assignments.append(TopicPartition(peek_topic, pid, start_offset))
                    remaining -= high - start_offset
            if assignments and _remaining_budget(deadline) > 0.05:
                consumer.assign(assignments)
                for _attempt in range(peek_limit + 2):
                    budget = _remaining_budget(deadline)
                    if len(samples) >= peek_limit or budget <= 0.05:
                        break
                    msg = consumer.poll(timeout=min(0.5, budget))
                    if msg is None or msg.error() is not None:
                        continue
                    raw_part = msg.partition()
                    raw_off = msg.offset()
                    if raw_part is None or raw_off is None:
                        continue
                    raw_key = msg.key()
                    key_str = (
                        scrub_string_value(raw_key.decode("utf-8", errors="replace"))[:256]
                        if isinstance(raw_key, bytes)
                        else None
                    )
                    ts_type, ts_ms = msg.timestamp()
                    ts_utc: datetime | None = None
                    if ts_type != confluent_kafka.TIMESTAMP_NOT_AVAILABLE and ts_ms >= 0:
                        try:
                            ts_utc = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
                        except (OverflowError, OSError, ValueError):
                            ts_utc = None
                    raw_val = msg.value()
                    samples.append(
                        KafkaInspectedMessageSample(
                            topic=msg.topic() or peek_topic,
                            partition=raw_part,
                            offset=raw_off,
                            key=key_str,
                            payload_preview=sanitize_message_preview(raw_val),
                            timestamp_utc=ts_utc,
                            truncated=bool(raw_val and len(raw_val) > MAX_PREVIEW_BYTES),
                        )
                    )
        return KafkaTopicInspectionOutcome(topics=tuple(topics), samples=tuple(samples))
    finally:
        consumer.close()


class KafkaBrokerTopicInspector:
    """Concurrency-bounded async Kafka AdminClient/Consumer topic & sample inspector."""

    def __init__(
        self,
        *,
        max_concurrency: int = MAX_CONCURRENT_BROKER_INSPECTIONS,
        timeout_seconds: float = DEFAULT_INSPECT_TIMEOUT_SECONDS,
    ) -> None:
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._timeout_seconds = max(0.5, float(timeout_seconds))

    async def inspect(
        self,
        *,
        bootstrap_servers: str,
        security_config: KafkaSecurityConfig | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
        peek_topic: str | None = None,
        peek_limit: int = 0,
    ) -> Result[KafkaTopicInspectionOutcome, DomainError]:
        valid_res = _validate_inspect_inputs(
            bootstrap_servers=bootstrap_servers,
            peek_topic=peek_topic,
            peek_limit=peek_limit,
        )
        if valid_res.is_err:
            return Result.fail(valid_res.unwrap_err())
        clean_brokers, clean_topic, clean_limit = valid_res.unwrap()

        loop = asyncio.get_running_loop()
        base_cfg: dict[str, LibrdkafkaConfigValue] = {
            "bootstrap.servers": clean_brokers,
            "socket.timeout.ms": int(self._timeout_seconds * 1000),
            "metadata.max.age.ms": int(self._timeout_seconds * 1000),
        }
        if security_config is not None:
            try:
                base_cfg.update(
                    build_librdkafka_security_config(
                        security_config,
                        oauth_token_provider=oauth_token_provider,
                        event_loop=loop,
                    )
                )
            except ValueError as exc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_BROKER_SECURITY_CONFIG",
                        message=scrub_string_value(str(exc)),
                        remediation_hint="Verify Kafka TLS/SASL security configuration on the connection.",
                    )
                )

        async with self._semaphore:
            try:
                outcome = await asyncio.wait_for(
                    asyncio.to_thread(
                        _sync_list_and_peek,
                        base_cfg=base_cfg,
                        peek_topic=clean_topic,
                        peek_limit=clean_limit,
                        timeout_seconds=self._timeout_seconds,
                    ),
                    timeout=self._timeout_seconds + 1.0,
                )
                return Result.ok(outcome)
            except TimeoutError:
                logger.error(
                    "kafka_topic_inspection_timed_out",
                    brokers=scrub_string_value(clean_brokers),
                    timeout_seconds=self._timeout_seconds,
                )
                return Result.fail(
                    TransientError(
                        code="BROKER_INSPECTION_TIMEOUT",
                        message=f"Kafka broker inspection timed out after {self._timeout_seconds:.1f}s.",
                        remediation_hint="Verify broker reachability, TLS/SASL settings, and firewall rules.",
                    )
                )
            except (KafkaException, RuntimeError, OSError) as exc:
                safe_err = scrub_string_value(str(exc))
                logger.error(
                    "kafka_topic_inspection_failed",
                    brokers=scrub_string_value(clean_brokers),
                    error=safe_err,
                )
                return Result.fail(
                    UpstreamFailureError(
                        code="BROKER_INSPECTION_FAILED",
                        message=f"Failed to inspect Kafka broker metadata: {safe_err}",
                        remediation_hint="Check broker host, port, credentials, and cluster ACLs.",
                    )
                )


__all__ = [
    "DEFAULT_INSPECT_TIMEOUT_SECONDS",
    "MAX_CONCURRENT_BROKER_INSPECTIONS",
    "MAX_PEEK_MESSAGES",
    "MAX_PREVIEW_BYTES",
    "KafkaBrokerTopicInspector",
    "KafkaInspectedMessageSample",
    "KafkaInspectedTopic",
    "KafkaTopicInspectionOutcome",
    "is_internal_broker_topic",
    "sanitize_message_preview",
]
