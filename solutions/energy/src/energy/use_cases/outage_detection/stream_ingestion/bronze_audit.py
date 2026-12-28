"""Bronze S3 archival and RawEventAudit lifecycle helpers for direct-ingest outage micro-batches."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Sequence
from datetime import UTC, datetime

import structlog

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from energy.use_cases.outage_detection.stream_ingestion.payload_parser import (
    INVALID_OUTAGE_PAYLOAD_CODE,
)
from security import scrub_json_dict, scrub_string_value
from seedwork import ConflictError, DomainError, JsonDict, JsonValue
from storage import ObjectStoragePort, StorageLayer

logger = structlog.get_logger(__name__)

_STORAGE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")
_RAW_AUDIT_INLINE_BUDGET_BYTES = INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES - 8_192


def _safe_storage_segment(raw: str, fallback: str) -> str:
    cleaned = _STORAGE_SEGMENT_RE.sub("_", raw.strip()).strip("._-")
    return cleaned[:120] if cleaned else fallback


async def persist_initial_batch_audit(
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    external_dedup_key: str,
    correlation_id: str | None,
    trace_id: str | None,
    source_topic: str,
    source_system: str,
    inbound_events: Sequence[JsonDict],
    received_count: int,
    rejected_count: int,
    received_at_utc: datetime,
) -> tuple[RawEventAudit | None, DomainError | None]:
    """Persist RawEventAudit before OMS fan-out, spilling >100 KiB payloads to Bronze S3.

    Returns ``(None, err)`` when a retryable database failure occurs so the caller NACKs the batch
    instead of silently dropping inbound raw-event visibility.
    """
    if raw_event_repo is None or not external_dedup_key:
        return (None, None)
    event_type = f"stream:{source_topic}"
    existing = await raw_event_repo.get_by_dedup_key(
        source_system=source_system,
        event_type=event_type,
        external_dedup_key=external_dedup_key,
    )
    if existing is not None:
        return (existing, None)

    scrubbed_events: list[JsonValue] = [scrub_json_dict(item) for item in inbound_events]
    full_payload: JsonDict = {
        "topic": source_topic,
        "batchId": external_dedup_key,
        "receivedCount": received_count,
        "rejectedCount": rejected_count,
        "truncated": False,
        "events": scrubbed_events,
    }
    full_encoded = json.dumps(full_payload, sort_keys=True).encode("utf-8")
    digest = hashlib.sha256(full_encoded).hexdigest()
    payload_bytes = len(full_encoded)

    request_payload_json: JsonDict | None = full_payload
    bronze_uri: str | None = None
    stored_payload_bytes = payload_bytes
    if payload_bytes > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
        if object_storage is not None:
            spill_res = await object_storage.put_partitioned(
                layer=StorageLayer.BRONZE,
                stream_name=_safe_storage_segment(
                    f"outage-stream-{source_system}", "outage-stream"
                ),
                batch_id=_safe_storage_segment(external_dedup_key, digest[:32]),
                data=full_encoded,
                extension="json",
                content_type="application/json",
                partition_date_utc=received_at_utc,
            )
            if spill_res.is_ok:
                bronze_uri = spill_res.unwrap()
                request_payload_json = None
            else:
                logger.error(
                    "outage_batch_raw_audit_spill_failed",
                    trace_id=trace_id,
                    batch_dedup_key=external_dedup_key,
                    error_code=spill_res.unwrap_err().code,
                )
        if bronze_uri is None:
            sample_events: list[JsonValue] = []
            used_bytes = 512
            for scrubbed_item in scrubbed_events:
                item_bytes = len(json.dumps(scrubbed_item, sort_keys=True).encode("utf-8")) + 2
                if used_bytes + item_bytes > _RAW_AUDIT_INLINE_BUDGET_BYTES:
                    break
                sample_events.append(scrubbed_item)
                used_bytes += item_bytes
            request_payload_json = {
                "topic": source_topic,
                "batchId": external_dedup_key,
                "receivedCount": received_count,
                "rejectedCount": rejected_count,
                "originalPayloadBytes": payload_bytes,
                "truncated": True,
                "events": sample_events,
            }
            truncated_encoded = json.dumps(request_payload_json, sort_keys=True).encode("utf-8")
            stored_payload_bytes = len(truncated_encoded)
            logger.error(
                "outage_batch_raw_audit_truncated_inline",
                trace_id=trace_id,
                batch_dedup_key=external_dedup_key,
                original_payload_bytes=payload_bytes,
                stored_payload_bytes=stored_payload_bytes,
                sampled_events=len(sample_events),
            )

    created_res = RawEventAudit.received(
        source_system=source_system,
        event_type=event_type,
        payload_sha256=digest,
        payload_bytes=stored_payload_bytes,
        received_at_utc=received_at_utc,
        external_dedup_key=external_dedup_key,
        trace_id=trace_id,
        correlation_id=correlation_id,
        http_status_code=202 if inbound_events else 422,
        request_payload_json=request_payload_json,
        bronze_uri=bronze_uri,
    )
    if created_res.is_err:
        logger.error(
            "outage_batch_raw_audit_build_failed",
            trace_id=trace_id,
            batch_dedup_key=external_dedup_key,
            error_code=created_res.unwrap_err().code,
        )
        return (None, None)
    audit_entry = created_res.unwrap()
    save_res = await raw_event_repo.save(audit_entry)
    if save_res.is_err:
        err = save_res.unwrap_err()
        if isinstance(err, ConflictError):
            deduped = await raw_event_repo.get_by_dedup_key(
                source_system=source_system,
                event_type=event_type,
                external_dedup_key=external_dedup_key,
            )
            return (deduped, None)
        logger.error(
            "outage_batch_raw_audit_save_failed",
            trace_id=trace_id,
            batch_dedup_key=external_dedup_key,
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return (None, err if err.retryable else None)
    return (save_res.unwrap(), None)


async def finalize_batch_audit(
    audit_entry: RawEventAudit | None,
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    correlation_id: str | None,
    received_count: int,
    processed_count: int,
    rejected_count: int,
    published_count: int,
    received_at_utc: datetime,
    clock: Callable[[], datetime],
    failure_error: DomainError | None = None,
) -> DomainError | None:
    """Update RawEventAudit terminal state without ever downgrading NORMALIZED records.

    Returns a retryable ``DomainError`` if persisting the terminal state transiently fails.
    """
    if raw_event_repo is None or audit_entry is None:
        return None
    if audit_entry.status is RawEventStatus.NORMALIZED:
        return None
    now_utc = max(clock().astimezone(UTC), received_at_utc)
    if failure_error is not None:
        if audit_entry.status is RawEventStatus.FAILED:
            return None
        response_payload: JsonDict = {
            "status": RawEventStatus.FAILED.value,
            "receivedCount": received_count,
            "processedCount": processed_count,
            "rejectedCount": rejected_count,
            "publishedCount": published_count,
            "errorCode": failure_error.code,
        }
        fail_res = audit_entry.mark_failed(
            error_code=failure_error.code[:64],
            processed_at_utc=now_utc,
            http_status_code=None,
            response_payload_json=response_payload,
        )
        if fail_res.is_err:
            logger.error(
                "outage_batch_raw_audit_finalize_failed",
                correlation_id=correlation_id,
                error_code=fail_res.unwrap_err().code,
            )
            return None
        save_res = await raw_event_repo.save(fail_res.unwrap())
    else:
        target_status = (
            RawEventStatus.NORMALIZED.value
            if processed_count > 0
            else RawEventStatus.QUARANTINED.value
        )
        response_payload = {
            "status": target_status,
            "receivedCount": received_count,
            "processedCount": processed_count,
            "rejectedCount": rejected_count,
            "publishedCount": published_count,
        }
        final_res = (
            audit_entry.mark_normalized(
                processed_at_utc=now_utc,
                http_status_code=200,
                response_payload_json=response_payload,
            )
            if processed_count > 0
            else audit_entry.mark_quarantined(
                reason_code=INVALID_OUTAGE_PAYLOAD_CODE,
                processed_at_utc=now_utc,
                http_status_code=422,
                response_payload_json=response_payload,
            )
        )
        if final_res.is_err:
            logger.error(
                "outage_batch_raw_audit_finalize_failed",
                correlation_id=correlation_id,
                error_code=final_res.unwrap_err().code,
            )
            return None
        save_res = await raw_event_repo.save(final_res.unwrap())

    if save_res.is_err:
        err = save_res.unwrap_err()
        if not isinstance(err, ConflictError):
            logger.error(
                "outage_batch_raw_audit_update_failed",
                correlation_id=correlation_id,
                retryable=err.retryable,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )
            if err.retryable:
                return err
    return None


__all__ = ["finalize_batch_audit", "persist_initial_batch_audit"]
