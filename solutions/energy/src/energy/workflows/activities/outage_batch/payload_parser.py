"""Strict JSON decoding, control/NUL sanitization, and outage stream message decoding."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from datetime import UTC, datetime

import structlog

from energy.entities.models import (
    InboundMeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
)
from seedwork import JsonDict, Result, ValidationError, unfreeze_json_mapping
from temporal import StreamBatchMessageDto, StreamMessageCoordinateDto

logger = structlog.get_logger(__name__)

_MAX_ID_LENGTH = 128
_MAX_VENDOR_LENGTH = 64
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


def _optional_bounded_str(
    payload: dict[str, object], key: str, *, max_len: int
) -> Result[str | None, ValidationError]:
    raw = payload.get(key)
    if raw is None:
        return Result.ok(None)
    if not isinstance(raw, str):
        return Result.fail(
            ValidationError(code="INVALID_OUTAGE_PAYLOAD", message=f"{key} must be a string")
        )
    if _CONTROL_CHAR_RE.search(raw):
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} contains forbidden control/NUL characters",
            )
        )
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} exceeds max length of {max_len} characters",
            )
        )
    return Result.ok(cleaned or None)


def _required_bounded_str(
    payload: dict[str, object], key: str, *, max_len: int
) -> Result[str, ValidationError]:
    raw = payload.get(key)
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} must be a non-empty string",
            )
        )
    if _CONTROL_CHAR_RE.search(raw):
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} contains forbidden control/NUL characters",
            )
        )
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} exceeds max length of {max_len} characters",
            )
        )
    return Result.ok(cleaned)


def _reject_non_standard_json_constant(token: str) -> object:
    raise ValueError(f"Non-standard JSON numeric constant '{token}' is forbidden")


def _contains_nul_byte(value: object) -> bool:
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, dict):
        return any(_contains_nul_byte(k) or _contains_nul_byte(v) for k, v in value.items())
    if isinstance(value, list):
        return any(_contains_nul_byte(item) for item in value)
    return False


def parse_outage_event_bytes(payload_bytes: bytes) -> Result[InboundMeterEvent, ValidationError]:
    """Parse and strictly validate a JSON-encoded Last-Gasp outage payload into InboundMeterEvent."""
    try:
        decoded = json.loads(
            payload_bytes.decode("utf-8"),
            parse_constant=_reject_non_standard_json_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, ValueError) as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"Invalid UTF-8 or JSON outage payload: {exc}",
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message="InboundMeterEvent payload must be a JSON object",
            )
        )

    ext_res = _required_bounded_str(decoded, "external_outage_id", max_len=_MAX_ID_LENGTH)
    if ext_res.is_err:
        return Result.fail(ext_res.unwrap_err())
    serial_res = _required_bounded_str(decoded, "meter_serial", max_len=_MAX_ID_LENGTH)
    if serial_res.is_err:
        return Result.fail(serial_res.unwrap_err())
    vendor_res = _required_bounded_str(decoded, "hes_vendor", max_len=_MAX_VENDOR_LENGTH)
    if vendor_res.is_err:
        return Result.fail(vendor_res.unwrap_err())
    ts_res = _required_bounded_str(decoded, "detected_at_utc", max_len=_MAX_ID_LENGTH)
    if ts_res.is_err:
        return Result.fail(ts_res.unwrap_err())
    try:
        detected_at = datetime.fromisoformat(ts_res.unwrap())
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"detected_at_utc is not valid ISO-8601: {exc}",
            )
        )
    if detected_at.tzinfo is None or detected_at.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message="detected_at_utc must be timezone-aware UTC",
            )
        )

    cat_res = _optional_bounded_str(decoded, "event_category", max_len=32)
    if cat_res.is_err:
        return Result.fail(cat_res.unwrap_err())
    raw_cat = cat_res.unwrap()
    if raw_cat is not None and raw_cat.upper() != MeterEventCategory.OUTAGE.value:
        return Result.fail(
            ValidationError(
                code="NON_OUTAGE_METER_EVENT",
                message=f"Outage telemetry stream refuses non-OUTAGE event_category '{raw_cat}'.",
            )
        )

    sev_res = _required_bounded_str(decoded, "severity", max_len=32)
    if sev_res.is_err:
        return Result.fail(sev_res.unwrap_err())
    try:
        severity = MeterEventSeverity(sev_res.unwrap().upper())
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"Unsupported outage severity: {sev_res.unwrap()}",
            )
        )

    type_code_res = _optional_bounded_str(decoded, "event_type_code", max_len=64)
    if type_code_res.is_err:
        return Result.fail(type_code_res.unwrap_err())
    sp_res = _optional_bounded_str(decoded, "service_point_id", max_len=_MAX_ID_LENGTH)
    if sp_res.is_err:
        return Result.fail(sp_res.unwrap_err())
    tx_res = _optional_bounded_str(decoded, "transformer_id", max_len=_MAX_ID_LENGTH)
    if tx_res.is_err:
        return Result.fail(tx_res.unwrap_err())
    fdr_res = _optional_bounded_str(decoded, "feeder_id", max_len=_MAX_ID_LENGTH)
    if fdr_res.is_err:
        return Result.fail(fdr_res.unwrap_err())

    raw_details = decoded.get("details_json")
    details_json: JsonDict | None = None
    if raw_details is not None:
        if not isinstance(raw_details, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_OUTAGE_PAYLOAD",
                    message="details_json must be a JSON object when provided",
                )
            )
        if _contains_nul_byte(raw_details):
            return Result.fail(
                ValidationError(
                    code="INVALID_OUTAGE_PAYLOAD",
                    message="details_json contains forbidden NUL characters",
                )
            )
        details_json = raw_details

    return Result.ok(
        InboundMeterEvent(
            external_event_id=ext_res.unwrap(),
            meter_serial=serial_res.unwrap(),
            hes_vendor=vendor_res.unwrap().lower(),
            detected_at_utc=detected_at.astimezone(UTC),
            event_category=MeterEventCategory.OUTAGE,
            event_type_code=type_code_res.unwrap(),
            severity=severity,
            service_point_id=sp_res.unwrap(),
            transformer_id=tx_res.unwrap(),
            feeder_id=fdr_res.unwrap(),
            details_json=details_json,
        )
    )


def decode_outage_messages(
    messages: Sequence[StreamBatchMessageDto],
    *,
    correlation_id: str | None = None,
) -> tuple[
    list[tuple[StreamBatchMessageDto, InboundMeterEvent]],
    list[JsonDict],
    list[StreamMessageCoordinateDto],
]:
    """Decode raw stream frames into validated InboundMeterEvent entries, snapshots, and rejects."""
    rejected: list[StreamMessageCoordinateDto] = []
    parsed_entries: list[tuple[StreamBatchMessageDto, InboundMeterEvent]] = []
    snapshots: list[JsonDict] = []

    for msg in messages:
        try:
            raw_bytes = msg.decode_payload_bytes()
        except ValueError as exc:
            logger.exception(
                "outage_telemetry_payload_rejected",
                correlation_id=correlation_id,
                message_id=msg.message_id,
                topic=msg.topic,
                error=str(exc),
            )
            rejected.append(StreamMessageCoordinateDto(ack_token=msg.ack_token))
            continue

        parsed_res = parse_outage_event_bytes(raw_bytes)
        if parsed_res.is_err:
            err = parsed_res.unwrap_err()
            logger.error(
                "outage_telemetry_payload_rejected",
                correlation_id=correlation_id,
                message_id=msg.message_id,
                topic=msg.topic,
                error_code=err.code,
                error=err.message,
            )
            rejected.append(StreamMessageCoordinateDto(ack_token=msg.ack_token))
            continue
        ev = parsed_res.unwrap()
        parsed_entries.append((msg, ev))
        snapshots.append(
            {
                "messageId": msg.message_id,
                "ackToken": msg.ack_token,
                "partition": msg.partition,
                "offset": msg.offset,
                "externalEventId": ev.external_event_id,
                "eventCategory": ev.event_category.value,
                "eventTypeCode": ev.event_type_code,
                "meterSerial": ev.meter_serial,
                "hesVendor": ev.hes_vendor,
                "severity": ev.severity.value,
                "detectedAtUtc": ev.detected_at_utc.isoformat(),
                "servicePointId": ev.service_point_id,
                "transformerId": ev.transformer_id,
                "feederId": ev.feeder_id,
                "detailsJson": (
                    unfreeze_json_mapping(ev.details_json) if ev.details_json is not None else None
                ),
            }
        )
    return parsed_entries, snapshots, rejected
