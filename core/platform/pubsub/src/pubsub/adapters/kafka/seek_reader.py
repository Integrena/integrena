"""Bounded, read-only single-offset Kafka reader for instant hot-tier audit payload lookup."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Callable

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from pubsub.adapters.kafka._auth import (
    LibrdkafkaConfigValue,
    build_librdkafka_security_config,
    parse_librdkafka_record,
)
from pubsub.domain import KafkaSecurityConfig, ReceivedMessage
from pubsub.ports import MessageSeekReaderPort, OAuthTokenProviderPort
from pubsub.topics import validate_topic_name
from security import scrub_string_value
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)

DEFAULT_SEEK_TIMEOUT_SECONDS = 2.0
MAX_CONCURRENT_OFFSET_SEEKS = 8


def _scrubbed_seek_error_cb(err: KafkaError) -> None:
    logger.warning(
        "librdkafka_offset_seek_error",
        code=err.code(),
        fatal=err.fatal(),
        error=scrub_string_value(str(err)),
    )


def _sync_read_at_offset(
    *,
    base_cfg: dict[str, LibrdkafkaConfigValue],
    topic: str,
    partition: int,
    offset: int,
    timeout_seconds: float,
    consumer_factory: Callable[[dict[str, LibrdkafkaConfigValue]], Consumer],
) -> Result[ReceivedMessage, DomainError]:
    deadline = time.monotonic() + timeout_seconds
    consumer_cfg: dict[str, LibrdkafkaConfigValue] = {
        **base_cfg,
        "group.id": f"integrena-seek-{uuid.uuid4().hex[:12]}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "error_cb": _scrubbed_seek_error_cb,
    }
    consumer = consumer_factory(consumer_cfg)
    try:
        tp = TopicPartition(topic, partition, offset)
        remaining = max(0.1, deadline - time.monotonic())
        low, high = consumer.get_watermark_offsets(tp, timeout=remaining, cached=False)
        if offset < low or offset >= high:
            return Result.fail(
                NotFoundError(
                    code="KAFKA_OFFSET_EXPIRED",
                    message=(
                        f"Kafka offset {topic}[{partition}]@{offset} is outside broker retention "
                        f"window [{low}, {high})."
                    ),
                    remediation_hint=(
                        "Wait for audit-archiver compaction to populate the RustFS cold bundle "
                        "or verify broker retention settings."
                    ),
                )
            )
        consumer.assign([tp])
        while True:
            left = deadline - time.monotonic()
            if left <= 0.0:
                return Result.fail(
                    TransientError(
                        code="KAFKA_OFFSET_SEEK_TIMEOUT",
                        message=f"Timed out reading {topic}[{partition}]@{offset}.",
                        remediation_hint="Retry payload lookup or verify Kafka broker latency.",
                    )
                )
            msg = consumer.poll(timeout=min(0.25, left))
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if err.code() == KafkaError._PARTITION_EOF:  # noqa: SLF001
                    return Result.fail(
                        NotFoundError(
                            code="KAFKA_OFFSET_EXPIRED",
                            message=f"Reached EOF before reading {topic}[{partition}]@{offset}.",
                            remediation_hint="Offset is no longer available on the Kafka broker.",
                        )
                    )
                safe_err = scrub_string_value(str(err))
                return Result.fail(
                    TransientError(
                        code="KAFKA_OFFSET_SEEK_FAILED",
                        message=f"Kafka read error at {topic}[{partition}]@{offset}: {safe_err}",
                        remediation_hint="Verify Kafka broker connectivity and read ACLs.",
                    )
                )
            parsed_res = parse_librdkafka_record(msg)
            if parsed_res.is_err:
                return Result.fail(parsed_res.unwrap_err())
            record = parsed_res.unwrap()
            if record.offset == offset:
                return Result.ok(record.message)
            if record.offset > offset:
                return Result.fail(
                    NotFoundError(
                        code="KAFKA_OFFSET_EXPIRED",
                        message=(
                            f"Kafka offset {topic}[{partition}]@{offset} was compacted or skipped "
                            f"(first available offset {record.offset})."
                        ),
                        remediation_hint="Use the archived RustFS bundle for compacted offsets.",
                    )
                )
    except (KafkaException, OSError, RuntimeError) as exc:
        safe_err = scrub_string_value(str(exc))
        return Result.fail(
            TransientError(
                code="KAFKA_OFFSET_SEEK_FAILED",
                message=f"Failed to seek {topic}[{partition}]@{offset}: {safe_err}",
                remediation_hint="Verify Kafka broker reachability and credentials.",
            )
        )
    finally:
        consumer.close()


class KafkaOffsetSeekReader(MessageSeekReaderPort):
    """Bounded, cancellation-safe direct-offset reader for Kafka topics."""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        security: KafkaSecurityConfig | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
        client_id: str = "pubsub-offset-seek-reader",
        max_concurrent_seeks: int = MAX_CONCURRENT_OFFSET_SEEKS,
        consumer_factory: Callable[[dict[str, LibrdkafkaConfigValue]], Consumer] = Consumer,
    ) -> None:
        clean_brokers = bootstrap_servers.strip()
        if not clean_brokers:
            raise ValueError("bootstrap_servers must be non-empty")
        if isinstance(max_concurrent_seeks, bool) or max_concurrent_seeks < 1:
            raise ValueError("max_concurrent_seeks must be >= 1")
        self._bootstrap_servers = clean_brokers
        self._security = security or KafkaSecurityConfig()
        self._oauth_token_provider = oauth_token_provider
        self._client_id = client_id.strip() or "pubsub-offset-seek-reader"
        self._semaphore = asyncio.Semaphore(max_concurrent_seeks)
        self._consumer_factory = consumer_factory

    async def read_at_offset(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        timeout_seconds: float = DEFAULT_SEEK_TIMEOUT_SECONDS,
    ) -> Result[ReceivedMessage, DomainError]:
        try:
            clean_topic = validate_topic_name(topic)
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_KAFKA_TOPIC",
                    message=str(exc),
                    remediation_hint="Provide a valid Kafka topic name.",
                )
            )
        if isinstance(partition, bool) or partition < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_KAFKA_PARTITION",
                    message="Kafka partition must be a non-negative integer.",
                    remediation_hint="Provide a valid partition >= 0.",
                )
            )
        if isinstance(offset, bool) or offset < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_KAFKA_OFFSET",
                    message="Kafka offset must be a non-negative integer.",
                    remediation_hint="Provide a valid offset >= 0.",
                )
            )
        if isinstance(timeout_seconds, bool) or timeout_seconds <= 0.0:
            timeout_seconds = DEFAULT_SEEK_TIMEOUT_SECONDS

        loop = asyncio.get_running_loop()
        base_cfg: dict[str, LibrdkafkaConfigValue] = {
            "bootstrap.servers": self._bootstrap_servers,
            "client.id": self._client_id,
            **build_librdkafka_security_config(
                self._security,
                oauth_token_provider=self._oauth_token_provider,
                event_loop=loop,
            ),
        }
        async with self._semaphore:
            return await asyncio.to_thread(
                _sync_read_at_offset,
                base_cfg=base_cfg,
                topic=clean_topic,
                partition=partition,
                offset=offset,
                timeout_seconds=timeout_seconds,
                consumer_factory=self._consumer_factory,
            )


__all__ = ["DEFAULT_SEEK_TIMEOUT_SECONDS", "MAX_CONCURRENT_OFFSET_SEEKS", "KafkaOffsetSeekReader"]
