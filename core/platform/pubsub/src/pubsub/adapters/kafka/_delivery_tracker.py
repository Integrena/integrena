"""Thread-safe per-batch librdkafka delivery tracker bridged to asyncio Futures."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import Sequence

import structlog
from confluent_kafka import KafkaError, KafkaException

from pubsub.adapters.kafka._auth import (
    LibrdkafkaMessageProtocol,
    LibrdkafkaProducerProtocol,
)
from pubsub.domain import PublishReceipt, PubSubEnvelope
from security import scrub_string_value
from seedwork import DomainError, InternalError, Result, TransientError

logger = structlog.get_logger(__name__)

_BACKPRESSURE_SLEEP_SECONDS = 0.005


def _resolve_future(future: asyncio.Future[None]) -> None:
    if not future.done():
        future.set_result(None)


class BatchDeliveryTracker:
    """Thread-safe per-batch delivery tracker resolving an asyncio Future without thread contention."""

    __slots__ = (
        "_destination_uri",
        "_done_future",
        "_errors",
        "_lock",
        "_loop",
        "_receipts",
        "_remaining",
        "_signalled",
        "_topic",
    )

    def __init__(
        self,
        *,
        destination_uri: str,
        topic: str,
        count: int,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self._destination_uri = destination_uri
        self._topic = topic
        self._loop = loop
        self._done_future: asyncio.Future[None] = loop.create_future()
        self._receipts: list[PublishReceipt | None] = [None] * count
        self._errors: list[str] = []
        self._remaining = count
        self._signalled = False
        self._lock = threading.Lock()
        if count == 0:
            self._signalled = True
            self._done_future.set_result(None)

    def _signal_done_locked(self) -> None:
        if self._signalled:
            return
        self._signalled = True
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(_resolve_future, self._done_future)

    @property
    def done_future(self) -> asyncio.Future[None]:
        return self._done_future

    def record_delivery(
        self, slot: int, err: KafkaError | None, delivered: LibrdkafkaMessageProtocol
    ) -> None:
        with self._lock:
            if err is not None:
                self._errors.append(scrub_string_value(str(err)))
            else:
                msg_topic = delivered.topic() or self._topic
                msg_part = delivered.partition()
                msg_off = delivered.offset()
                if msg_part is None or msg_part < 0 or msg_off is None or msg_off < 0:
                    self._errors.append(
                        "Broker returned invalid delivery coordinates "
                        f"(partition={msg_part}, offset={msg_off})"
                    )
                else:
                    self._receipts[slot] = PublishReceipt(
                        destination_uri=self._destination_uri,
                        topic=msg_topic,
                        message_id=f"{msg_topic}:{msg_part}:{msg_off}",
                        broker_ref=f"{msg_part}:{msg_off}",
                        partition=msg_part,
                        offset=msg_off,
                    )
            self._remaining -= 1
            if self._remaining <= 0:
                self._signal_done_locked()

    def record_enqueue_abort(self, *, unqueued_count: int, reason: str | None = None) -> None:
        with self._lock:
            if reason is not None:
                self._errors.append(reason)
            if unqueued_count > 0:
                self._remaining -= unqueued_count
            if self._remaining <= 0:
                self._signal_done_locked()

    @property
    def is_done(self) -> bool:
        with self._lock:
            return self._remaining <= 0

    def has_errors(self) -> bool:
        with self._lock:
            return bool(self._errors)

    def snapshot(self) -> tuple[list[PublishReceipt | None], list[str], int]:
        with self._lock:
            return (list(self._receipts), list(self._errors), self._remaining)


class SlotDeliveryCallback:
    """Zero-closure slotted callback binding a batch tracker and slot index."""

    __slots__ = ("_slot", "_tracker")

    def __init__(self, tracker: BatchDeliveryTracker, slot: int) -> None:
        self._tracker = tracker
        self._slot = slot

    def __call__(self, err: KafkaError | None, delivered: LibrdkafkaMessageProtocol) -> None:
        self._tracker.record_delivery(self._slot, err, delivered)


async def enqueue_batch_envelopes(
    *,
    producer: LibrdkafkaProducerProtocol,
    topic: str,
    envelopes: Sequence[PubSubEnvelope],
    tracker: BatchDeliveryTracker,
    deadline: float,
) -> int:
    """Enqueue envelopes onto librdkafka with non-blocking async backpressure retries."""
    backpressure_retries = 0
    enqueued_count = 0
    for idx, env in enumerate(envelopes):
        key_bytes = env.partition_key.encode("utf-8") if env.partition_key else None
        hdr_list: list[tuple[str, bytes | str | None]] = [
            (k, v.encode("utf-8")) for k, v in env.to_wire_headers().items()
        ]
        callback = SlotDeliveryCallback(tracker, idx)

        enqueued = False
        while True:
            try:
                producer.produce(
                    topic,
                    value=env.payload_bytes,
                    key=key_bytes,
                    headers=hdr_list,
                    on_delivery=callback,
                )
                enqueued = True
                enqueued_count += 1
                break
            except BufferError:
                backpressure_retries += 1
                rem_s = deadline - time.monotonic()
                if rem_s <= 0.0:
                    tracker.record_enqueue_abort(
                        unqueued_count=len(envelopes) - enqueued_count,
                        reason="librdkafka producer queue remained full until timeout",
                    )
                    break
                await asyncio.sleep(min(_BACKPRESSURE_SLEEP_SECONDS, rem_s))
                if tracker.has_errors():
                    tracker.record_enqueue_abort(unqueued_count=len(envelopes) - enqueued_count)
                    break
            except (KafkaException, OSError, RuntimeError) as exc:
                tracker.record_enqueue_abort(
                    unqueued_count=len(envelopes) - enqueued_count,
                    reason=scrub_string_value(str(exc)),
                )
                break

        if not enqueued:
            break
        if tracker.has_errors():
            tracker.record_enqueue_abort(unqueued_count=len(envelopes) - enqueued_count)
            break
    return backpressure_retries


def finalize_batch_delivery(
    *,
    tracker: BatchDeliveryTracker,
    topic: str,
    expected_count: int,
    fatal_error: str | None,
) -> Result[tuple[PublishReceipt, ...], DomainError]:
    """Build the final ``Result`` for a completed or timed-out batch delivery tracker."""
    raw_receipts, delivery_errors, remaining = tracker.snapshot()
    if remaining > 0:
        delivery_errors.append(f"{remaining} messages timed out before broker acknowledgment")

    if delivery_errors:
        joined = "; ".join(delivery_errors[:3])
        logger.error(
            "kafka_publish_delivery_failed",
            topic=topic,
            batch_size=expected_count,
            fatal=fatal_error is not None,
            error=joined,
        )
        if fatal_error is not None:
            return Result.fail(
                InternalError(
                    code="KAFKA_PRODUCER_FATAL",
                    message=(
                        f"librdkafka producer entered a fatal error state during delivery to "
                        f"'{topic}': {fatal_error}"
                    ),
                    remediation_hint=(
                        "Recreate the KafkaMessagePublisher instance after resolving the broker fault."
                    ),
                )
            )
        return Result.fail(
            TransientError(
                code="KAFKA_PUBLISH_FAILED",
                message=f"Delivery failed for topic '{topic}': {joined}",
                remediation_hint="Check broker ISR health, topic ACLs, and delivery timeout.",
            )
        )

    final_receipts = tuple(r for r in raw_receipts if r is not None)
    if len(final_receipts) != expected_count:
        return Result.fail(
            TransientError(
                code="KAFKA_PUBLISH_FAILED",
                message=(
                    f"Incomplete delivery receipts for '{topic}': "
                    f"expected {expected_count}, received {len(final_receipts)}."
                ),
                remediation_hint="Retry publication idempotently and inspect broker delivery logs.",
            )
        )
    return Result.ok(final_receipts)


__all__ = [
    "BatchDeliveryTracker",
    "SlotDeliveryCallback",
    "enqueue_batch_envelopes",
    "finalize_batch_delivery",
]
