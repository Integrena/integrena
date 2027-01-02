"""Untouched raw-byte loading, SHA-256 verification, dedup, and RawEventAudit persistence."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

import structlog

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from security import scrub_string_value
from seedwork import ConflictError, JsonDict, JsonValue
from storage import ObjectStoragePort, StorageLayer
from webhooks import DataWebhookEnvelope

logger = structlog.get_logger(__name__)


class FramePrepStatus(StrEnum):
    """Outcome of preparing one Kafka DATA webhook frame before canonical ingestion."""

    READY = "READY"
    DUPLICATE_ACK = "DUPLICATE_ACK"
    REJECT_DLQ = "REJECT_DLQ"
    RETRY_NACK = "RETRY_NACK"


@dataclass(frozen=True, slots=True)
class PreparedWebhookFrame:
    """Validated, SHA-256-verified, audited webhook frame with extracted JSON records."""

    status: FramePrepStatus
    ack_token: str
    envelope: DataWebhookEnvelope
    raw_event: RawEventAudit | None = None
    records: tuple[JsonDict, ...] = ()
    error_reason: str | None = None


def _extract_json_records(decoded: object) -> tuple[JsonDict, ...] | None:
    if isinstance(decoded, dict):
        nested = decoded.get("records")
        if isinstance(nested, list):
            if not all(isinstance(item, dict) for item in nested):
                return None
            return tuple(nested)
        return (decoded,)
    if isinstance(decoded, list):
        if not all(isinstance(item, dict) for item in decoded):
            return None
        return tuple(decoded)
    return None


def _build_audit_json(decoded: object) -> JsonDict:
    if isinstance(decoded, dict):
        return dict(decoded)
    if isinstance(decoded, list):
        items: list[JsonValue] = list(decoded)
        return {"records": items}
    return {"value": str(decoded)}


async def _load_and_verify_raw_bytes(
    envelope: DataWebhookEnvelope,
    *,
    object_storage: ObjectStoragePort | None,
) -> tuple[FramePrepStatus, bytes | None, str | None]:
    if envelope.raw_body_b64 is not None:
        raw_res = envelope.decode_inline_raw_bytes()
        if raw_res.is_err:
            return (FramePrepStatus.REJECT_DLQ, None, raw_res.unwrap_err().message)
        raw_bytes = raw_res.unwrap()
        if raw_bytes is None:
            return (FramePrepStatus.REJECT_DLQ, None, "Inline raw_body_b64 decoded to None.")
    elif envelope.bronze_uri is not None:
        if object_storage is None:
            return (
                FramePrepStatus.RETRY_NACK,
                None,
                "ObjectStoragePort is not configured to fetch spilled webhook payload.",
            )
        obj_res = await object_storage.get_bytes(envelope.bronze_uri)
        if obj_res.is_err:
            err = obj_res.unwrap_err()
            if err.retryable:
                return (FramePrepStatus.RETRY_NACK, None, err.message)
            return (FramePrepStatus.REJECT_DLQ, None, err.message)
        raw_bytes = obj_res.unwrap()
    else:
        return (
            FramePrepStatus.REJECT_DLQ,
            None,
            "Envelope lacks both raw_body_b64 and bronze_uri.",
        )

    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha != envelope.payload_sha256:
        logger.error(
            "webhook_stream_sha256_mismatch_rejected",
            trace_id=envelope.trace_id,
            endpoint_slug=envelope.endpoint_slug,
            expected_sha256=envelope.payload_sha256,
            actual_sha256=actual_sha,
        )
        return (
            FramePrepStatus.REJECT_DLQ,
            None,
            "Webhook payload SHA-256 digest mismatch against envelope.",
        )
    return (FramePrepStatus.READY, raw_bytes, None)


async def prepare_and_audit_frame(
    *,
    ack_token: str,
    envelope: DataWebhookEnvelope,
    raw_event_repo: RawEventAuditRepositoryPort,
    object_storage: ObjectStoragePort | None,
    now_utc: datetime,
) -> PreparedWebhookFrame:
    """Verify SHA-256, deduplicate idempotently, persist untouched RawEventAudit, and extract records."""
    load_status, raw_bytes, load_err = await _load_and_verify_raw_bytes(
        envelope, object_storage=object_storage
    )
    if load_status is not FramePrepStatus.READY or raw_bytes is None:
        return PreparedWebhookFrame(
            status=load_status,
            ack_token=ack_token,
            envelope=envelope,
            error_reason=load_err,
        )

    existing_received: RawEventAudit | None = None
    if envelope.external_dedup_key is not None:
        existing = await raw_event_repo.get_by_source_and_dedup_key(
            source_system=envelope.endpoint_slug,
            external_dedup_key=envelope.external_dedup_key,
        )
        if existing is not None:
            if existing.status is not RawEventStatus.RECEIVED:
                return PreparedWebhookFrame(
                    status=FramePrepStatus.DUPLICATE_ACK,
                    ack_token=ack_token,
                    envelope=envelope,
                    raw_event=existing,
                )
            existing_received = existing

    try:
        decoded: object = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return PreparedWebhookFrame(
            status=FramePrepStatus.REJECT_DLQ,
            ack_token=ack_token,
            envelope=envelope,
            error_reason=f"Invalid UTF-8 JSON webhook payload: {exc}",
        )

    records = _extract_json_records(decoded)
    if records is None:
        return PreparedWebhookFrame(
            status=FramePrepStatus.REJECT_DLQ,
            ack_token=ack_token,
            envelope=envelope,
            error_reason="DATA webhook payload must be a JSON object or array of objects.",
        )

    if existing_received is not None:
        return PreparedWebhookFrame(
            status=FramePrepStatus.READY,
            ack_token=ack_token,
            envelope=envelope,
            raw_event=existing_received,
            records=records,
        )

    bronze_uri = envelope.bronze_uri
    request_payload_json: JsonDict | None = None
    if bronze_uri is None:
        if len(raw_bytes) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
            if object_storage is None:
                return PreparedWebhookFrame(
                    status=FramePrepStatus.RETRY_NACK,
                    ack_token=ack_token,
                    envelope=envelope,
                    error_reason="ObjectStoragePort required to archive >100 KiB raw audit payload.",
                )
            spill_res = await object_storage.put_partitioned(
                layer=StorageLayer.BRONZE,
                stream_name=f"ingress-{envelope.endpoint_slug}",
                batch_id=envelope.trace_id,
                data=raw_bytes,
                extension="json",
                content_type="application/json",
                partition_date_utc=now_utc.astimezone(UTC),
            )
            if spill_res.is_err:
                spill_err = spill_res.unwrap_err()
                status = (
                    FramePrepStatus.RETRY_NACK
                    if spill_err.retryable
                    else FramePrepStatus.REJECT_DLQ
                )
                return PreparedWebhookFrame(
                    status=status,
                    ack_token=ack_token,
                    envelope=envelope,
                    error_reason=spill_err.message,
                )
            bronze_uri = spill_res.unwrap()
        else:
            request_payload_json = _build_audit_json(decoded)

    audit_res = RawEventAudit.received(
        source_system=envelope.endpoint_slug,
        event_type=envelope.event_name or "*",
        external_dedup_key=envelope.external_dedup_key,
        payload_sha256=envelope.payload_sha256,
        payload_bytes=len(raw_bytes),
        trace_id=envelope.trace_id,
        correlation_id=envelope.correlation_id,
        http_status_code=202,
        request_payload_json=request_payload_json,
        bronze_uri=bronze_uri,
        received_at_utc=envelope.received_at_utc,
    )
    if audit_res.is_err:
        return PreparedWebhookFrame(
            status=FramePrepStatus.REJECT_DLQ,
            ack_token=ack_token,
            envelope=envelope,
            error_reason=audit_res.unwrap_err().message,
        )

    save_res = await raw_event_repo.save(audit_res.unwrap())
    if save_res.is_err:
        save_err = save_res.unwrap_err()
        if isinstance(save_err, ConflictError):
            if envelope.external_dedup_key is not None:
                raced = await raw_event_repo.get_by_source_and_dedup_key(
                    source_system=envelope.endpoint_slug,
                    external_dedup_key=envelope.external_dedup_key,
                )
                if raced is not None and raced.status is RawEventStatus.RECEIVED:
                    return PreparedWebhookFrame(
                        status=FramePrepStatus.READY,
                        ack_token=ack_token,
                        envelope=envelope,
                        raw_event=raced,
                        records=records,
                    )
            return PreparedWebhookFrame(
                status=FramePrepStatus.DUPLICATE_ACK,
                ack_token=ack_token,
                envelope=envelope,
            )
        if save_err.retryable:
            return PreparedWebhookFrame(
                status=FramePrepStatus.RETRY_NACK,
                ack_token=ack_token,
                envelope=envelope,
                error_reason=scrub_string_value(save_err.message),
            )
        return PreparedWebhookFrame(
            status=FramePrepStatus.REJECT_DLQ,
            ack_token=ack_token,
            envelope=envelope,
            error_reason=scrub_string_value(save_err.message),
        )

    return PreparedWebhookFrame(
        status=FramePrepStatus.READY,
        ack_token=ack_token,
        envelope=envelope,
        raw_event=save_res.unwrap(),
        records=records,
    )


__all__ = [
    "FramePrepStatus",
    "PreparedWebhookFrame",
    "prepare_and_audit_frame",
]
