"""Kafka-backed hot-path StreamAuditTapPort publishing raw byte pairs with <2ms latency."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from datetime import datetime

from audit.stream_archive.bundle_codec import serialize_tap_frame_json
from audit.stream_archive.ports import HotAuditRef, StreamAuditTapFrame, StreamAuditTapPort
from pubsub.domain import PubSubEnvelope
from pubsub.ports import MessagePublisherPort
from pubsub.topics import audit_payloads_topic_for
from seedwork import DomainError, Result, TransientError, utc_now

_AUDIT_TAP_EVENT_TYPE = "platform.audit.payload_frame"


class KafkaStreamAuditTap(StreamAuditTapPort):
    """Pipelined batch publisher tapping raw inbound+outbound pairs to internal audit Kafka."""

    def __init__(
        self,
        *,
        publisher: MessagePublisherPort,
        topic: str | None = None,
        app_slug: str | None = None,
        scheme: str = "kafka",
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._publisher = publisher
        self._topic = topic.strip() if topic else audit_payloads_topic_for(app_slug)
        self._destination_uri = f"{scheme.strip().lower()}://{self._topic}"
        self._clock = clock
        self._started = False
        self._start_lock = asyncio.Lock()

    async def _ensure_started(self) -> None:
        if self._started:
            return
        async with self._start_lock:
            if not self._started:
                await self._publisher.start()
                self._started = True

    @property
    def topic(self) -> str:
        return self._topic

    async def publish_tap_batch(
        self, frames: Sequence[StreamAuditTapFrame]
    ) -> Result[tuple[HotAuditRef, ...], DomainError]:
        if not frames:
            return Result.ok(())
        await self._ensure_started()
        now_utc = self._clock()
        envelopes: list[PubSubEnvelope] = []
        for frame in frames:
            payload_bytes = serialize_tap_frame_json(frame)
            env_res = PubSubEnvelope.create(
                event_type=_AUDIT_TAP_EVENT_TYPE,
                payload_bytes=payload_bytes,
                partition_key=frame.trace_id,
                correlation_id=frame.trace_id,
                produced_at_utc=now_utc,
            )
            if env_res.is_err:
                return Result.fail(env_res.unwrap_err())
            envelopes.append(env_res.unwrap())

        pub_res = await self._publisher.publish_batch(self._destination_uri, envelopes)
        if pub_res.is_err:
            return Result.fail(pub_res.unwrap_err())
        receipts = pub_res.unwrap()
        if len(receipts) != len(frames):
            return Result.fail(
                TransientError(
                    code="AUDIT_TAP_RECEIPT_MISMATCH",
                    message=(
                        f"Audit tap returned {len(receipts)} receipts for {len(frames)} frames."
                    ),
                    remediation_hint="Retry the batch to preserve exact hot audit offset pointers.",
                )
            )
        refs: list[HotAuditRef] = []
        for receipt in receipts:
            if receipt.partition is None or receipt.offset is None:
                return Result.fail(
                    TransientError(
                        code="AUDIT_TAP_MISSING_OFFSET",
                        message="Audit tap broker receipt omitted partition or offset.",
                        remediation_hint="Verify Kafka producer acks='all' is enabled for audit tap.",
                    )
                )
            refs.append(
                HotAuditRef(
                    topic=receipt.topic,
                    partition=receipt.partition,
                    offset=receipt.offset,
                )
            )
        return Result.ok(tuple(refs))


__all__ = ["KafkaStreamAuditTap"]
