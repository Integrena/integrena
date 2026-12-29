"""High-throughput librdkafka (confluent-kafka) pipelined publisher with single-poller async Futures."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import Sequence

import structlog
from confluent_kafka import KafkaException

from pubsub.adapters.kafka._auth import (
    ConfluentProducerAdapter,
    LibrdkafkaConfigValue,
    LibrdkafkaProducerProtocol,
    build_librdkafka_security_config,
)
from pubsub.adapters.kafka._delivery_tracker import (
    BatchDeliveryTracker,
    enqueue_batch_envelopes,
    finalize_batch_delivery,
)
from pubsub.domain import (
    KAFKA_WIRE_FRAMING_HEADROOM_BYTES,
    BrokerScheme,
    KafkaProducerConfig,
    PublishReceipt,
    PubSubEnvelope,
)
from pubsub.ports import (
    MessagePublisherPort,
    OAuthTokenProviderPort,
    SchemaValidatorPort,
)
from pubsub.registry import parse_broker_uri
from security import scrub_string_value
from seedwork import DomainError, InternalError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)

_ACTIVE_POLL_SECONDS = 0.01
_IDLE_POLL_SECONDS = 0.05
_ZERO_SERVED_SPIN_THRESHOLD_SECONDS = 0.002
_SPIN_BACKOFF_SECONDS = 0.005
_POLLER_JOIN_TIMEOUT_SECONDS = 2.0


def _producer_closed_error(
    message: str = "KafkaMessagePublisher has already been closed.",
) -> InternalError:
    return InternalError(
        code="PRODUCER_CLOSED",
        message=message,
        remediation_hint="Create a new KafkaMessagePublisher instance before publishing.",
    )


class KafkaMessagePublisher(MessagePublisherPort):
    """Pipelined librdkafka producer driven by one shared poller thread and asyncio Futures."""

    def __init__(
        self,
        config: KafkaProducerConfig,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
        producer: LibrdkafkaProducerProtocol | None = None,
    ) -> None:
        self._config = config
        self._schema_validator = schema_validator
        self._oauth_token_provider = oauth_token_provider
        self._producer = producer
        self._owns_producer = producer is None
        self._started = False
        self._closing = False
        self._closed = False
        self._fatal_error: str | None = None
        self._in_flight_publishes = 0
        self._lifecycle_lock = asyncio.Lock()
        self._all_drained = asyncio.Event()
        self._all_drained.set()
        self._poller_stop = threading.Event()
        self._poller_thread: threading.Thread | None = None

    def _build_producer_config(
        self, *, event_loop: asyncio.AbstractEventLoop | None = None
    ) -> dict[str, LibrdkafkaConfigValue]:
        cfg: dict[str, LibrdkafkaConfigValue] = {
            "bootstrap.servers": self._config.bootstrap_servers,
            "client.id": self._config.client_id,
            "acks": self._config.acks,
            "compression.type": self._config.compression_type,
            "linger.ms": self._config.linger_ms,
            "message.max.bytes": self._config.max_request_size + KAFKA_WIRE_FRAMING_HEADROOM_BYTES,
            "request.timeout.ms": self._config.request_timeout_ms,
            "delivery.timeout.ms": self._config.delivery_timeout_ms,
            "enable.idempotence": self._config.enable_idempotence,
        }
        cfg.update(
            build_librdkafka_security_config(
                self._config.security,
                oauth_token_provider=self._oauth_token_provider,
                event_loop=event_loop,
            )
        )
        return cfg

    def _on_fatal_error(self, message: str) -> None:
        self._fatal_error = message

    def _start_poller_thread(self, producer: LibrdkafkaProducerProtocol) -> None:
        if self._poller_thread is not None and self._poller_thread.is_alive():
            return
        self._poller_stop.clear()

        def _poll_loop() -> None:
            while not self._poller_stop.is_set():
                poll_timeout = (
                    _ACTIVE_POLL_SECONDS if self._in_flight_publishes > 0 else _IDLE_POLL_SECONDS
                )
                t0 = time.monotonic()
                try:
                    served = producer.poll(poll_timeout)
                except (KafkaException, OSError, RuntimeError) as exc:
                    logger.error(
                        "kafka_producer_poller_error",
                        client_id=self._config.client_id,
                        error=scrub_string_value(str(exc)),
                    )
                    self._poller_stop.wait(_IDLE_POLL_SECONDS)
                    continue
                if served == 0 and (time.monotonic() - t0) < _ZERO_SERVED_SPIN_THRESHOLD_SECONDS:
                    self._poller_stop.wait(_SPIN_BACKOFF_SECONDS)

        thread = threading.Thread(
            target=_poll_loop,
            name=f"kafka-poll-{self._config.client_id[:32]}",
            daemon=True,
        )
        thread.start()
        self._poller_thread = thread

    async def _stop_poller_thread(self) -> None:
        self._poller_stop.set()
        thread = self._poller_thread
        self._poller_thread = None
        if thread is not None and thread.is_alive():
            await asyncio.to_thread(thread.join, _POLLER_JOIN_TIMEOUT_SECONDS)

    async def _ensure_producer_started_locked(self) -> None:
        if self._started:
            return
        if self._producer is None:
            loop = asyncio.get_running_loop()
            cfg = self._build_producer_config(event_loop=loop)
            self._producer = await asyncio.to_thread(
                ConfluentProducerAdapter, cfg, on_fatal_error=self._on_fatal_error
            )
        self._started = True
        self._start_poller_thread(self._producer)

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._closed or self._closing:
                raise RuntimeError("KafkaMessagePublisher has been closed and cannot be restarted.")
            if self._started:
                return
            try:
                await self._ensure_producer_started_locked()
            except KafkaException as exc:
                safe_err = scrub_string_value(str(exc))
                logger.error("kafka_producer_start_failed", error=safe_err)
                raise RuntimeError(f"librdkafka producer start failed: {safe_err}") from None

    async def flush(self) -> None:
        if self._producer is not None and self._started:
            timeout_s = self._config.delivery_timeout_ms / 1000.0
            remaining = await asyncio.to_thread(self._producer.flush, timeout_s)
            if remaining > 0:
                logger.error(
                    "kafka_producer_flush_incomplete",
                    remaining_messages=remaining,
                    timeout_s=timeout_s,
                )

    async def close(self) -> None:
        async with self._lifecycle_lock:
            if self._closed:
                return
            self._closing = True
        await self._all_drained.wait()
        async with self._lifecycle_lock:
            try:
                await self._stop_poller_thread()
                if self._producer is not None and self._started:
                    timeout_s = self._config.delivery_timeout_ms / 1000.0
                    remaining = await asyncio.to_thread(self._producer.flush, timeout_s)
                    if remaining > 0:
                        logger.error(
                            "kafka_producer_close_flush_incomplete",
                            remaining_messages=remaining,
                            timeout_s=timeout_s,
                        )
            finally:
                self._started = False
                self._closed = True
                if self._owns_producer:
                    self._producer = None

    async def publish(
        self,
        destination_uri: str,
        envelope: PubSubEnvelope,
    ) -> Result[PublishReceipt, DomainError]:
        res = await self.publish_batch(destination_uri, (envelope,))
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(res.unwrap()[0])

    async def _acquire_active_producer(
        self, topic: str
    ) -> Result[LibrdkafkaProducerProtocol, DomainError]:
        async with self._lifecycle_lock:
            if self._closed or self._closing:
                return Result.fail(_producer_closed_error())
            if not self._started:
                try:
                    await self._ensure_producer_started_locked()
                except ValueError as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.error("kafka_producer_config_invalid", topic=topic, error=safe_err)
                    return Result.fail(
                        ValidationError(
                            code="INVALID_BROKER_CONFIG",
                            message=f"Invalid librdkafka producer configuration for '{topic}': {safe_err}",
                            remediation_hint="Verify bootstrap_servers, TLS certs, and SASL/OAuth configuration.",
                        )
                    )
                except (KafkaException, OSError, RuntimeError) as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.error("kafka_producer_start_failed", topic=topic, error=safe_err)
                    return Result.fail(
                        TransientError(
                            code="KAFKA_PUBLISH_FAILED",
                            message=f"Failed to initialize librdkafka producer for '{topic}': {safe_err}",
                            remediation_hint="Verify bootstrap_servers, TLS certs, and SASL credentials.",
                        )
                    )
            producer = self._producer
            if producer is None:
                return Result.fail(
                    _producer_closed_error("KafkaMessagePublisher is not initialized.")
                )
            self._in_flight_publishes += 1
            self._all_drained.clear()
            return Result.ok(producer)

    async def publish_batch(
        self,
        destination_uri: str,
        envelopes: Sequence[PubSubEnvelope],
    ) -> Result[tuple[PublishReceipt, ...], DomainError]:
        if self._fatal_error is not None:
            return Result.fail(
                InternalError(
                    code="KAFKA_PRODUCER_FATAL",
                    message=f"librdkafka producer entered a fatal error state: {self._fatal_error}",
                    remediation_hint="Recreate the KafkaMessagePublisher instance after resolving the broker/ACL fault.",
                )
            )
        if self._closed or self._closing:
            return Result.fail(_producer_closed_error())
        parsed = parse_broker_uri(destination_uri)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        scheme, topic = parsed.unwrap()
        if scheme != BrokerScheme.KAFKA.value:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=f"KafkaMessagePublisher only supports 'kafka://' URIs (got '{scheme}://').",
                    remediation_hint="Route non-Kafka URIs via BrokerTransportRegistry.",
                )
            )
        if not envelopes:
            return Result.ok(())

        if self._schema_validator is not None:
            for env in envelopes:
                val_res = self._schema_validator.validate(
                    topic=topic, payload_bytes=env.payload_bytes, schema_id=env.schema_id
                )
                if val_res.is_err:
                    return Result.fail(val_res.unwrap_err())

        prod_res = await self._acquire_active_producer(topic)
        if prod_res.is_err:
            return Result.fail(prod_res.unwrap_err())
        producer = prod_res.unwrap()

        try:
            loop = asyncio.get_running_loop()
            timeout_s = self._config.delivery_timeout_ms / 1000.0
            deadline = time.monotonic() + timeout_s
            tracker = BatchDeliveryTracker(
                destination_uri=destination_uri, topic=topic, count=len(envelopes), loop=loop
            )
            backpressure_retries = await enqueue_batch_envelopes(
                producer=producer,
                topic=topic,
                envelopes=envelopes,
                tracker=tracker,
                deadline=deadline,
            )
            if backpressure_retries > 0:
                logger.warning(
                    "kafka_producer_backpressure_polled",
                    topic=topic,
                    batch_size=len(envelopes),
                    backpressure_retries=backpressure_retries,
                )

            if not tracker.is_done:
                rem_s = max(0.0, deadline - time.monotonic())
                if rem_s > 0.0:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(asyncio.shield(tracker.done_future), timeout=rem_s)
        finally:
            # Synchronous zero-await decrement guarantees CancelledError cannot deadlock close().
            self._in_flight_publishes = max(0, self._in_flight_publishes - 1)
            if self._in_flight_publishes == 0:
                self._all_drained.set()

        return finalize_batch_delivery(
            tracker=tracker,
            topic=topic,
            expected_count=len(envelopes),
            fatal_error=self._fatal_error,
        )
