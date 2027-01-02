"""Background async audit-archiver compacting Kafka audit frames into RustFS .igb bundles."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime

import structlog

from audit.stream_archive.bundle_codec import deserialize_tap_frame_json, pack_audit_bundle
from audit.stream_archive.ports import (
    BundleCodec,
    ColdBundleAttachment,
    ColdBundleBackfillPort,
    ColdBundleRef,
    StreamAuditTapFrame,
    format_hot_audit_ref,
)
from pubsub.domain import BatchDisposition, ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, Result, generate_id, utc_now
from storage.ports import ObjectStoragePort, StorageLayer

logger = structlog.get_logger(__name__)

AUDIT_BUNDLE_ID_PREFIX = "ig_bnd"
AUDIT_BUNDLE_STREAM_NAME = "stream_bundles"
AUDIT_BUNDLE_EXTENSION = "igb"


@dataclass(frozen=True, slots=True)
class AuditArchiverBatchOutcome:
    """Summary of one compacted RustFS ``.igb`` bundle flush."""

    bundle_uri: str
    frame_count: int
    bundle_bytes: int
    backfill_updated_count: int


class StreamAuditArchiverHandler:
    """DIRECT_INGEST micro-batch consumer compacting ``integrena.audit.payloads`` to RustFS .igb.

    Flushes every consumed micro-batch into a single packed ``.igb`` object (per-record ZLIB
    compression for O(1) HTTP Range reads) and bulk-attaches cold byte-range refs to
    ``raw_event_audit`` and ``delivery_ledger``. If RustFS or PostgreSQL fails, returns
    ``BatchDisposition.nack_all()`` so Kafka retries without ever impacting live delivery.
    """

    def __init__(
        self,
        *,
        object_storage: ObjectStoragePort,
        backfill_targets: Sequence[ColdBundleBackfillPort],
        codec: BundleCodec = BundleCodec.ZLIB,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._storage = object_storage
        self._backfill_targets = tuple(backfill_targets)
        self._codec = codec
        self._clock = clock
        self.last_outcome: AuditArchiverBatchOutcome | None = None

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if not messages:
            return BatchDisposition.ack_all()

        valid_pairs: list[tuple[str, StreamAuditTapFrame]] = []
        reject_overrides: list[tuple[str, ConsumerVerdict]] = []

        for msg in messages:
            if msg.partition is None or msg.offset is None:
                reject_overrides.append((msg.ack_token, ConsumerVerdict.REJECT))
                continue
            frame_res = deserialize_tap_frame_json(msg.payload_bytes)
            if frame_res.is_err:
                logger.warning(
                    "audit_archiver_corrupt_frame_rejected",
                    topic=msg.topic,
                    partition=msg.partition,
                    offset=msg.offset,
                    error_code=frame_res.unwrap_err().code,
                )
                reject_overrides.append((msg.ack_token, ConsumerVerdict.REJECT))
                continue
            hot_ref = format_hot_audit_ref(
                topic=msg.topic, partition=msg.partition, offset=msg.offset
            )
            valid_pairs.append((hot_ref, frame_res.unwrap()))

        if not valid_pairs:
            return BatchDisposition(
                default_verdict=ConsumerVerdict.ACK, overrides=tuple(reject_overrides)
            )

        flush_res = await self.compact_and_backfill(valid_pairs)
        if flush_res.is_err:
            err = flush_res.unwrap_err()
            logger.error(
                "audit_archiver_bundle_flush_failed",
                frame_count=len(valid_pairs),
                error_code=err.code,
                error=err.message,
            )
            return BatchDisposition.nack_all()

        self.last_outcome = flush_res.unwrap()
        return BatchDisposition(
            default_verdict=ConsumerVerdict.ACK, overrides=tuple(reject_overrides)
        )

    async def compact_and_backfill(
        self, pairs: Sequence[tuple[str, StreamAuditTapFrame]]
    ) -> Result[AuditArchiverBatchOutcome, DomainError]:
        now_utc = self._clock()
        frames = [frame for _, frame in pairs]
        packed = pack_audit_bundle(frames, codec=self._codec)
        bundle_id = generate_id(AUDIT_BUNDLE_ID_PREFIX)

        put_res = await self._storage.put_partitioned(
            layer=StorageLayer.AUDIT,
            stream_name=AUDIT_BUNDLE_STREAM_NAME,
            batch_id=bundle_id,
            data=packed.bundle_bytes,
            extension=AUDIT_BUNDLE_EXTENSION,
            content_type="application/octet-stream",
            partition_date_utc=now_utc,
        )
        if put_res.is_err:
            return Result.fail(put_res.unwrap_err())
        bundle_uri = put_res.unwrap()

        attachments = tuple(
            ColdBundleAttachment(
                payload_hot_ref=hot_ref,
                cold_ref=ColdBundleRef(
                    bundle_uri=bundle_uri,
                    byte_offset=entry.byte_offset,
                    byte_length=entry.byte_length,
                    codec=entry.codec,
                    frame_sha256=entry.frame_sha256,
                ),
            )
            for (hot_ref, _), entry in zip(pairs, packed.entries, strict=True)
        )

        total_updated = 0
        for target in self._backfill_targets:
            upd_res = await target.attach_cold_bundle_refs_batch(attachments)
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            total_updated += upd_res.unwrap()

        logger.info(
            "audit_archiver_bundle_compacted",
            bundle_uri=bundle_uri,
            frame_count=len(frames),
            bundle_bytes=len(packed.bundle_bytes),
            backfill_updated_count=total_updated,
        )
        return Result.ok(
            AuditArchiverBatchOutcome(
                bundle_uri=bundle_uri,
                frame_count=len(frames),
                bundle_bytes=len(packed.bundle_bytes),
                backfill_updated_count=total_updated,
            )
        )


__all__ = [
    "AUDIT_BUNDLE_EXTENSION",
    "AUDIT_BUNDLE_ID_PREFIX",
    "AUDIT_BUNDLE_STREAM_NAME",
    "AuditArchiverBatchOutcome",
    "StreamAuditArchiverHandler",
]
