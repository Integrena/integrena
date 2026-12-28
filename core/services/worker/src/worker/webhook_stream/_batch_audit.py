"""Micro-batch inbound RawEventAudit rollup and validation quarantine persistence."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

import structlog

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from pubsub import ConsumerVerdict
from security import scrub_string_value
from seedwork import JsonDict, JsonValue
from worker.webhook_stream._audit_loader import PreparedWebhookFrame
from worker.webhook_stream.coalescer import (
    CoalescedRecordItem,
    extract_natural_key,
    extract_record_timestamp_epoch,
)

logger = structlog.get_logger(__name__)

WEBHOOK_MICRO_BATCH_EVENT_TYPE = "webhook.micro_batch"
PARTIAL_BATCH_QUARANTINE_REASON = "PARTIAL_BATCH_QUARANTINED"
MAX_MICRO_BATCH_INLINE_BYTES = 80_000


@dataclass(frozen=True, slots=True)
class QuarantinedFrameFailure:
    """Structured validation rejection details for one quarantined DATA webhook frame."""

    reason_code: str
    message: str
    remediation_hint: str
    record_key: str | None = None


async def mark_raw_event_quarantined(
    raw_event_repo: RawEventAuditRepositoryPort,
    raw_event: RawEventAudit,
    failure: QuarantinedFrameFailure,
    *,
    batch_trace_id: str,
    now_utc: datetime,
) -> bool:
    """Transition a RawEventAudit row to QUARANTINED; returns True when caller must NACK/retry."""
    payload: JsonDict = {
        "error_code": failure.reason_code,
        "error": failure.message[:512],
        "remediation_hint": failure.remediation_hint[:512],
        "batch_trace_id": batch_trace_id,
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
        return False
    save_res = await raw_event_repo.save(q_res.unwrap())
    if save_res.is_err:
        err = save_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_quarantine_save_failed",
            raw_event_id=raw_event.id,
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return bool(err.retryable)
    return False


def _build_bounded_micro_batch_payload(
    *,
    ready_frames: Sequence[PreparedWebhookFrame],
    quarantined_by_token: Mapping[str, QuarantinedFrameFailure],
    batch_trace_id: str,
    quarantined_raw_event_ids: Sequence[str],
) -> tuple[JsonDict, bytes]:
    """Build a bounded JSONB rollup listing all inbound webhooks in a multi-frame micro-batch."""
    events_full: list[JsonValue] = []
    events_compact: list[JsonValue] = []
    for frame in ready_frames:
        failure = quarantined_by_token.get(frame.ack_token)
        raw_ev = frame.raw_event
        entry_base: dict[str, JsonValue] = {
            "trace_id": frame.envelope.trace_id,
            "raw_event_id": raw_ev.id if raw_ev is not None else None,
            "event_type": frame.envelope.event_name or "*",
            "status": (
                RawEventStatus.QUARANTINED.value
                if failure is not None
                else RawEventStatus.NORMALIZED.value
            ),
            "payload_bytes": frame.envelope.payload_bytes,
        }
        if failure is not None:
            entry_base["quarantine_reason_code"] = failure.reason_code
            entry_base["error"] = failure.message[:256]
            if failure.record_key is not None:
                entry_base["record_key"] = failure.record_key
        if raw_ev is not None and raw_ev.bronze_uri is not None:
            entry_base["bronze_uri"] = raw_ev.bronze_uri
        events_compact.append(dict(entry_base))
        full_entry = dict(entry_base)
        if raw_ev is not None and raw_ev.request_payload_json is not None:
            full_entry["payload"] = raw_ev.request_payload_json
        events_full.append(full_entry)

    q_ids_val: list[JsonValue] = list(quarantined_raw_event_ids)
    full_doc: JsonDict = {
        "batch_trace_id": batch_trace_id,
        "event_count": len(ready_frames),
        "quarantined_count": len(quarantined_raw_event_ids),
        "quarantined_raw_event_ids": q_ids_val,
        "events": events_full,
    }
    encoded_full = json.dumps(full_doc, separators=(",", ":"), sort_keys=True).encode("utf-8")
    if len(encoded_full) <= MAX_MICRO_BATCH_INLINE_BYTES:
        return full_doc, encoded_full

    compact_doc: JsonDict = {
        "batch_trace_id": batch_trace_id,
        "event_count": len(ready_frames),
        "quarantined_count": len(quarantined_raw_event_ids),
        "quarantined_raw_event_ids": q_ids_val,
        "events_truncated": True,
        "events": events_compact[:50],
    }
    encoded_compact = json.dumps(compact_doc, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return compact_doc, encoded_compact


async def persist_micro_batch_inbound_audit(
    *,
    raw_event_repo: RawEventAuditRepositoryPort,
    ready_frames: Sequence[PreparedWebhookFrame],
    quarantined_by_token: Mapping[str, QuarantinedFrameFailure],
    batch_trace_id: str,
    batch_corr_id: str,
    now_utc: datetime,
) -> bool:
    """Persist a batch-scoped RawEventAudit rollup for multi-frame micro-batches.

    Returns ``True`` on retryable DB failure so the caller NACKs the Kafka batch.
    """
    if len(ready_frames) <= 1:
        return False
    quarantined_ids = [
        frame.raw_event.id
        for frame in ready_frames
        if frame.raw_event is not None and frame.ack_token in quarantined_by_token
    ]
    doc, encoded = _build_bounded_micro_batch_payload(
        ready_frames=ready_frames,
        quarantined_by_token=quarantined_by_token,
        batch_trace_id=batch_trace_id,
        quarantined_raw_event_ids=quarantined_ids,
    )
    total_raw_bytes = sum(frame.envelope.payload_bytes for frame in ready_frames)
    received_res = RawEventAudit.received(
        source_system=ready_frames[0].envelope.endpoint_slug,
        event_type=WEBHOOK_MICRO_BATCH_EVENT_TYPE,
        external_dedup_key=f"microbatch:{batch_trace_id}",
        payload_sha256=hashlib.sha256(encoded).hexdigest(),
        payload_bytes=total_raw_bytes,
        trace_id=batch_trace_id,
        correlation_id=batch_corr_id,
        http_status_code=202,
        request_payload_json=doc,
        received_at_utc=ready_frames[0].envelope.received_at_utc,
    )
    if received_res.is_err:
        return False
    base_ev = received_res.unwrap()
    if quarantined_ids:
        first_fail = next(iter(quarantined_by_token.values()))
        final_res = base_ev.mark_quarantined(
            reason_code=PARTIAL_BATCH_QUARANTINE_REASON,
            processed_at_utc=now_utc,
            http_status_code=207,
            response_payload_json={
                "quarantined_count": len(quarantined_ids),
                "first_error_code": first_fail.reason_code,
                "first_error": first_fail.message[:256],
            },
        )
    else:
        final_res = base_ev.mark_normalized(processed_at_utc=now_utc, http_status_code=202)
    if final_res.is_err:
        return False
    save_res = await raw_event_repo.save(final_res.unwrap())
    if save_res.is_err:
        err = save_res.unwrap_err()
        logger.error(
            "webhook_stream_micro_batch_audit_save_failed",
            batch_trace_id=batch_trace_id,
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return bool(err.retryable)
    return False


async def finalize_frame_and_batch_audits(
    *,
    raw_event_repo: RawEventAuditRepositoryPort,
    ready_frames: Sequence[PreparedWebhookFrame],
    quarantined_by_token: Mapping[str, QuarantinedFrameFailure],
    verdicts: dict[str, ConsumerVerdict],
    batch_trace_id: str,
    batch_corr_id: str,
    now_utc: datetime,
) -> bool:
    """Update per-frame RawEventAudit statuses + verdicts and persist multi-frame batch rollup."""
    from worker.webhook_stream._observability import mark_raw_event_normalized

    for frame in ready_frames:
        failure = quarantined_by_token.get(frame.ack_token)
        verdicts[frame.ack_token] = (
            ConsumerVerdict.REJECT if failure is not None else ConsumerVerdict.ACK
        )
        if frame.raw_event is None:
            continue
        retry_audit = (
            await mark_raw_event_quarantined(
                raw_event_repo,
                frame.raw_event,
                failure,
                batch_trace_id=batch_trace_id,
                now_utc=now_utc,
            )
            if failure is not None
            else await mark_raw_event_normalized(raw_event_repo, frame.raw_event, now_utc)
        )
        if retry_audit:
            return True
    return await persist_micro_batch_inbound_audit(
        raw_event_repo=raw_event_repo,
        ready_frames=ready_frames,
        quarantined_by_token=quarantined_by_token,
        batch_trace_id=batch_trace_id,
        batch_corr_id=batch_corr_id,
        now_utc=now_utc,
    )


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


__all__ = [
    "PARTIAL_BATCH_QUARANTINE_REASON",
    "WEBHOOK_MICRO_BATCH_EVENT_TYPE",
    "QuarantinedFrameFailure",
    "build_coalesced_items",
    "finalize_frame_and_batch_audits",
    "mark_raw_event_quarantined",
    "persist_micro_batch_inbound_audit",
]
