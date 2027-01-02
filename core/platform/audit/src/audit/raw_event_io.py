"""Industry-agnostic RawEventAudit Claim-Check JSON loading and normalization helpers."""

from __future__ import annotations

import json
from datetime import datetime

import structlog

from audit.domain import RawEventAudit, RawEventStatus
from audit.ports import RawEventAuditRepositoryPort
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


async def load_raw_event_json_payload(
    raw_event_repo: RawEventAuditRepositoryPort,
    object_storage: ObjectStoragePort,
    *,
    raw_event_id: str,
    bronze_uri: str | None = None,
) -> Result[tuple[RawEventAudit | None, JsonDict], DomainError]:
    """Load inline JSON or Bronze Claim-Check JSON object for a RawEventAudit reference."""
    resolved_uri = bronze_uri
    raw_event: RawEventAudit | None = None
    if raw_event_id.strip():
        raw_event = await raw_event_repo.get_by_id(raw_event_id)
        if raw_event is not None:
            if raw_event.request_payload_json is not None:
                return Result.ok((raw_event, dict(raw_event.request_payload_json)))
            if raw_event.bronze_uri:
                resolved_uri = raw_event.bronze_uri
        elif not resolved_uri:
            return Result.fail(
                NotFoundError(
                    code="RAW_EVENT_NOT_FOUND",
                    message=f"RawEventAudit '{raw_event_id}' was not found.",
                    remediation_hint="Ensure inbound event is persisted prior to workflow dispatch.",
                )
            )
    if not resolved_uri:
        return Result.fail(
            ValidationError(
                code="MISSING_RAW_EVENT_PAYLOAD",
                message="Neither inline request_payload_json nor bronze_uri is available.",
                remediation_hint="Provide a persisted raw_event_id or bronze_uri Claim-Check.",
            )
        )
    bytes_res = await object_storage.get_bytes(resolved_uri)
    if bytes_res.is_err:
        return Result.fail(bytes_res.unwrap_err())
    try:
        parsed: object = json.loads(bytes_res.unwrap().decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_RAW_EVENT_JSON",
                message=f"Inbound payload at '{resolved_uri}' is not valid JSON: {exc}",
                remediation_hint="Inspect the raw Bronze object for malformed JSON.",
            )
        )
    if not isinstance(parsed, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_RAW_EVENT_SHAPE",
                message="Inbound payload root must be a JSON object.",
                remediation_hint="Send a valid UTF-8 JSON object.",
            )
        )
    return Result.ok((raw_event, {str(k): v for k, v in parsed.items()}))


async def mark_raw_event_normalized_best_effort(
    raw_event_repo: RawEventAuditRepositoryPort,
    raw_event_id: str | None,
    *,
    now_utc: datetime,
    log_prefix: str = "raw_event",
) -> None:
    """Transition a RawEventAudit row to NORMALIZED if not already terminal, logging errors only."""
    if not raw_event_id or not raw_event_id.strip():
        return
    raw_event = await raw_event_repo.get_by_id(raw_event_id)
    if raw_event is None or raw_event.status is RawEventStatus.NORMALIZED:
        return
    processed_at = max(now_utc, raw_event.received_at_utc)
    norm_res = raw_event.mark_normalized(processed_at_utc=processed_at)
    if norm_res.is_err:
        err = norm_res.unwrap_err()
        logger.error(
            f"{log_prefix}_normalize_transition_failed",
            raw_event_id=raw_event_id,
            current_status=raw_event.status.value,
            error_code=err.code,
            error=err.message,
        )
        return
    save_res = await raw_event_repo.save(norm_res.unwrap())
    if save_res.is_err:
        logger.error(
            f"{log_prefix}_normalize_save_failed",
            raw_event_id=raw_event_id,
            error=save_res.unwrap_err().message,
        )


__all__ = [
    "load_raw_event_json_payload",
    "mark_raw_event_normalized_best_effort",
]
