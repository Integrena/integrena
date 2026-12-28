"""Batch TraceEvent and TraceRecordLink lineage persistence for direct-ingest outage streams."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from datetime import UTC, datetime

import structlog

from audit import RawEventAudit
from connections import ExecutionEngine
from database import DatabaseError
from delivery_ledger.domain import DeliveryStatus
from energy.domain.models import EnergyEntity, MeterEvent, MeterEventStatus
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from security import scrub_string_value
from seedwork import DomainError, JsonDict, generate_id
from strace import (
    TRACE_EVENT_ID_PREFIX,
    TRACE_ID_PREFIX,
    TraceEvent,
    TraceEventType,
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    TraceRepositoryPort,
)

logger = structlog.get_logger(__name__)

OUTAGE_STREAM_ACTOR = "energy.outage_stream"
_TRACE_HEADER_KEYS: tuple[str, ...] = ("x-trace-id", "trace-id", "trace_id")
_CORRELATION_HEADER_KEYS: tuple[str, ...] = (
    "x-correlation-id",
    "correlation-id",
    "correlation_id",
)


def _first_header_value(messages: Sequence[ReceivedMessage], keys: tuple[str, ...]) -> str | None:
    for msg in messages:
        for key in keys:
            val = msg.headers.get(key)
            if val and val.strip():
                return val.strip()[:128]
    return None


def derive_batch_identity(
    messages: Sequence[ReceivedMessage],
    *,
    source_topic: str,
    explicit_correlation_id: str | None,
    explicit_trace_id: str | None,
) -> tuple[str, str, str | None]:
    """Derive deterministic (batch_dedup_key, trace_id, external_correlation_id).

    ``trace_id`` is Integrena's internal end-to-end trace identifier; ``external_correlation_id``
    is strictly reserved for caller-supplied external correlation IDs (``None`` when absent so
    downstream peers receive ``trace_id`` via ``X-Correlation-Id``).
    """
    canonical_tokens = "\n".join(sorted(msg.ack_token for msg in messages))
    digest = hashlib.sha256(f"{source_topic}\n{canonical_tokens}".encode()).hexdigest()
    external_correlation_id = (
        explicit_correlation_id.strip()
        if explicit_correlation_id and explicit_correlation_id.strip()
        else _first_header_value(messages, _CORRELATION_HEADER_KEYS)
    )
    batch_dedup_key = external_correlation_id or f"outage-{digest[:16]}"
    resolved_trace_id = (
        explicit_trace_id.strip()
        if explicit_trace_id and explicit_trace_id.strip()
        else (
            _first_header_value(messages, _TRACE_HEADER_KEYS) or f"{TRACE_ID_PREFIX}_{digest[:20]}"
        )
    )
    return batch_dedup_key, resolved_trace_id, external_correlation_id


def disposition_for_rejected(rejected_tokens: Sequence[str]) -> BatchDisposition:
    """Build a BatchDisposition rejecting only malformed/conflicting ack_tokens to DLQ."""
    if not rejected_tokens:
        return BatchDisposition.ack_all()
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.ACK,
        overrides=dict.fromkeys(rejected_tokens, ConsumerVerdict.REJECT),
    )


def _meter_event_summary(record: MeterEvent) -> str:
    location = record.feeder_id or record.transformer_id or record.meter_serial
    return f"{record.severity.value} · {location}"


async def persist_outage_stream_trace(
    *,
    trace_repo: TraceRepositoryPort | None,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None,
    trace_id: str,
    correlation_id: str | None,
    source_topic: str,
    audit_entry: RawEventAudit | None,
    persisted_records: Sequence[MeterEvent],
    received_count: int,
    published_count: int,
    rejected_count: int,
    completed_at_utc: datetime,
    failure_error: DomainError | None = None,
) -> bool:
    """Batch-persist TraceRecordLinks and one TraceEvent for Customer Support <2s lineage lookup.

    Returns ``True`` only when a retryable database error occurs on ``trace_record_link_repo`` so
    the caller can NACK the Kafka batch without silently dropping lineage.
    """
    completed_at = completed_at_utc.astimezone(UTC)

    if trace_record_link_repo is not None and persisted_records and failure_error is None:
        links = [
            TraceRecordLink.create(
                trace_id=trace_id,
                entity_key=EnergyEntity.METER_EVENT.explorer_key,
                record_id=rec.id,
                display_key=rec.external_event_id,
                secondary_key=rec.meter_serial,
                summary=_meter_event_summary(rec),
                status=rec.status.value,
                delivery_status=(
                    DeliveryStatus.DELIVERED.value if rec.status is MeterEventStatus.OPEN else None
                ),
                created_at_utc=completed_at,
            )
            for rec in persisted_records
        ]
        link_res = await trace_record_link_repo.bulk_upsert(links)
        if link_res.is_err:
            err = link_res.unwrap_err()
            logger.error(
                "outage_stream_trace_links_upsert_failed",
                trace_id=trace_id,
                correlation_id=correlation_id,
                retryable=err.retryable,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )
            if err.retryable:
                return True

    if trace_repo is not None:
        is_failed = failure_error is not None or (
            len(persisted_records) == 0 and rejected_count > 0
        )
        metadata: JsonDict = {
            "topic": source_topic,
            "execution_engine": ExecutionEngine.STREAM_DIRECT.value,
            "raw_event_id": audit_entry.id if audit_entry is not None else None,
            "received_count": received_count,
            "upserted_count": len(persisted_records),
            "published_count": published_count,
            "rejected_count": rejected_count,
        }
        if failure_error is not None:
            metadata["error_code"] = failure_error.code
            metadata["error_message"] = scrub_string_value(failure_error.message)[:512]

        event = TraceEvent(
            id=generate_id(TRACE_EVENT_ID_PREFIX),
            trace_id=trace_id,
            original_trace_id=trace_id,
            correlation_id=correlation_id,
            event_type=TraceEventType.FAILED.value if is_failed else TraceEventType.COMPLETED.value,
            actor=OUTAGE_STREAM_ACTOR,
            created_at=completed_at,
            metadata=metadata,
        )
        try:
            await trace_repo.save_all_trace_events([event])
        except (DatabaseError, OSError, RuntimeError) as exc:
            logger.exception(
                "outage_stream_trace_event_save_failed",
                trace_id=trace_id,
                correlation_id=correlation_id,
                error=scrub_string_value(str(exc)),
            )

    return False


__all__ = [
    "OUTAGE_STREAM_ACTOR",
    "derive_batch_identity",
    "disposition_for_rejected",
    "persist_outage_stream_trace",
]
