"""Continuous-stream RawEventAudit, TraceRecordLink, TraceEvent, and progress helpers (zero fake SyncRuns, zero N+1)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ExecutionEngine,
    IngestedRecordRef,
)
from database import DatabaseError
from pubsub import ConsumerVerdict
from security import scrub_string_value
from seedwork import JsonDict, generate_id
from strace import (
    TRACE_EVENT_ID_PREFIX,
    TraceEvent,
    TraceEventType,
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    TraceRepositoryPort,
)
from worker.webhook_stream._audit_loader import PreparedWebhookFrame
from worker.webhook_stream.coalescer import (
    CoalescedRecordItem,
    extract_natural_key,
    extract_record_timestamp_epoch,
)

logger = structlog.get_logger(__name__)

WEBHOOK_STREAM_ACTOR = "worker.webhook_stream"


@dataclass(frozen=True, slots=True)
class QuarantinedFrameFailure:
    """Structured validation rejection details for one quarantined DATA webhook frame."""

    reason_code: str
    message: str
    remediation_hint: str
    record_key: str | None = None


def build_coalesced_items(
    ready_frames: Sequence[PreparedWebhookFrame],
) -> list[CoalescedRecordItem]:
    """Flatten prepared webhook frames into deterministic coalescer input items."""
    items: list[CoalescedRecordItem] = []
    seq = 0
    for frame in ready_frames:
        if frame.raw_event is None:
            continue
        corr = frame.envelope.correlation_id or frame.envelope.trace_id
        for rec in frame.records:
            seq += 1
            items.append(
                CoalescedRecordItem(
                    ack_token=frame.ack_token,
                    raw_event_id=frame.raw_event.id,
                    trace_id=frame.envelope.trace_id,
                    correlation_id=corr,
                    record=rec,
                    natural_key=extract_natural_key(rec),
                    updated_at_epoch=extract_record_timestamp_epoch(
                        rec, fallback_utc=frame.envelope.received_at_utc
                    ),
                    sequence_no=seq,
                )
            )
    return items


def transition_raw_event_normalized(
    raw_event: RawEventAudit,
    now_utc: datetime,
) -> RawEventAudit | None:
    """Transition a RawEventAudit row to NORMALIZED in memory; returns None on invalid transition."""
    norm_res = raw_event.mark_normalized(processed_at_utc=now_utc)
    if norm_res.is_err:
        err = norm_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_normalize_transition_failed",
            raw_event_id=raw_event.id,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return None
    return norm_res.unwrap()


def transition_raw_event_quarantined(
    raw_event: RawEventAudit,
    failure: QuarantinedFrameFailure,
    now_utc: datetime,
) -> RawEventAudit | None:
    """Transition a RawEventAudit row to QUARANTINED in memory; returns None on invalid transition."""
    payload: JsonDict = {
        "error_code": failure.reason_code,
        "error": failure.message[:512],
        "remediation_hint": failure.remediation_hint[:512],
    }
    if failure.record_key is not None:
        payload["record_key"] = failure.record_key
    q_res = raw_event.mark_quarantined(
        reason_code=failure.reason_code[:64],
        processed_at_utc=now_utc,
        http_status_code=422,
        response_payload_json=payload,
    )
    if q_res.is_err:
        err = q_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_quarantine_transition_failed",
            raw_event_id=raw_event.id,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return None
    return q_res.unwrap()


async def finalize_frame_audits(
    *,
    raw_event_repo: RawEventAuditRepositoryPort,
    ready_frames: Sequence[PreparedWebhookFrame],
    quarantined_by_token: Mapping[str, QuarantinedFrameFailure],
    verdicts: dict[str, ConsumerVerdict],
    now_utc: datetime,
) -> bool:
    """Batch-persist per-frame RawEventAudit status transitions in ONE DB transaction (zero N+1)."""
    updated_events: list[RawEventAudit] = []
    for frame in ready_frames:
        failure = quarantined_by_token.get(frame.ack_token)
        verdicts[frame.ack_token] = (
            ConsumerVerdict.REJECT if failure is not None else ConsumerVerdict.ACK
        )
        if frame.raw_event is None:
            continue
        transitioned = (
            transition_raw_event_quarantined(frame.raw_event, failure, now_utc)
            if failure is not None
            else transition_raw_event_normalized(frame.raw_event, now_utc)
        )
        if transitioned is not None:
            updated_events.append(transitioned)

    if not updated_events:
        return False

    save_res = await raw_event_repo.save_batch(updated_events)
    if save_res.is_err:
        err = save_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_batch_save_failed",
            event_count=len(updated_events),
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return bool(err.retryable)
    return False


async def finalize_webhook_stream_observability(
    *,
    connection_repo: ConnectionRepositoryPort,
    trace_repo: TraceRepositoryPort | None,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None,
    connection: ConnectionSpec,
    entity: ConnectionEntityConfig,
    ready_frames: Sequence[PreparedWebhookFrame],
    quarantined_by_token: Mapping[str, QuarantinedFrameFailure],
    ingested_links: Sequence[tuple[str, IngestedRecordRef]],
    records_synced: int,
    completed_at_utc: datetime,
) -> bool:
    """Batch-persist trace_record_links, TraceEvents, and entity sync progress (zero SyncRuns, zero N+1).

    Returns ``True`` when a retryable database failure occurs so the caller NACKs the Kafka batch.
    """
    completed_at = completed_at_utc.astimezone(UTC)

    if trace_record_link_repo is not None and ingested_links:
        links: list[TraceRecordLink] = []
        seen_pairs: set[tuple[str, str, str]] = set()
        for item_trace_id, ref in ingested_links:
            key = (item_trace_id, ref.entity_key, ref.record_id)
            if key in seen_pairs:
                continue
            seen_pairs.add(key)
            links.append(
                TraceRecordLink.create(
                    trace_id=item_trace_id,
                    entity_key=ref.entity_key,
                    record_id=ref.record_id,
                    display_key=ref.display_key,
                    secondary_key=ref.secondary_key,
                    summary=ref.summary,
                    status=ref.status,
                    created_at_utc=completed_at,
                )
            )
        link_res = await trace_record_link_repo.bulk_upsert(links)
        if link_res.is_err:
            err = link_res.unwrap_err()
            logger.error(
                "webhook_stream_trace_links_upsert_failed",
                entity_id=entity.id,
                retryable=err.retryable,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )
            if err.retryable:
                return True

    if trace_repo is not None and ready_frames:
        trace_events = [
            TraceEvent(
                id=generate_id(TRACE_EVENT_ID_PREFIX),
                trace_id=frame.envelope.trace_id,
                original_trace_id=frame.envelope.trace_id,
                correlation_id=frame.envelope.correlation_id or frame.envelope.trace_id,
                event_type=(
                    TraceEventType.FAILED.value
                    if frame.ack_token in quarantined_by_token
                    else TraceEventType.COMPLETED.value
                ),
                actor=WEBHOOK_STREAM_ACTOR,
                created_at=completed_at,
                metadata={
                    "connection_id": connection.id,
                    "connection_entity_id": entity.id,
                    "raw_event_id": frame.raw_event.id if frame.raw_event is not None else None,
                    "execution_engine": ExecutionEngine.STREAM_DIRECT.value,
                    **(
                        {
                            "quarantine_reason_code": quarantined_by_token[
                                frame.ack_token
                            ].reason_code
                        }
                        if frame.ack_token in quarantined_by_token
                        else {}
                    ),
                },
            )
            for frame in ready_frames
        ]
        try:
            await trace_repo.save_all_trace_events(trace_events)
        except (DatabaseError, OSError, RuntimeError) as exc:
            logger.error(
                "webhook_stream_trace_events_batch_save_failed",
                entity_id=entity.id,
                event_count=len(trace_events),
                error=scrub_string_value(str(exc)),
            )

    if records_synced > 0:
        prog_res = await connection_repo.record_entity_sync_progress(
            entity_id=entity.id,
            checkpoint_cursor=entity.checkpoint_cursor,
            records_synced_delta=records_synced,
            synced_at_utc=completed_at,
        )
        if prog_res.is_err:
            err = prog_res.unwrap_err()
            logger.error(
                "webhook_stream_entity_progress_update_failed",
                entity_id=entity.id,
                retryable=err.retryable,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )
            if err.retryable:
                return True
    return False


__all__ = [
    "WEBHOOK_STREAM_ACTOR",
    "QuarantinedFrameFailure",
    "build_coalesced_items",
    "finalize_frame_audits",
    "finalize_webhook_stream_observability",
    "transition_raw_event_normalized",
    "transition_raw_event_quarantined",
]
