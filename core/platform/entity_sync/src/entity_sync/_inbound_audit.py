"""Plain-English RawEventAudit builders for Flow-4 platform Entity Sync Kafka inbound streams."""

from __future__ import annotations

import hashlib
from datetime import datetime

from audit import RawEventAudit, RawEventStatus
from entity_sync._enums import ENTITY_SYNC_INBOUND_TOPIC, EntitySyncErrorCode
from pubsub.domain import ReceivedMessage
from security import scrub_json_dict, scrub_string_value
from seedwork import JsonDict

INBOUND_AUDIT_EVENT_TYPE = "platform.entity_sync.inbound"
DEFAULT_INBOUND_SOURCE = "entity_sync_stream"


def build_inbound_raw_audit(
    *,
    msg: ReceivedMessage,
    now_utc: datetime,
    source_system: str,
    status: RawEventStatus,
    payload_json: JsonDict | None,
    trace_id: str | None = None,
    correlation_id: str | None = None,
    quarantine_code: str | None = None,
    remediation_hint: str | None = None,
) -> RawEventAudit | None:
    """Create a RawEventAudit row capturing raw inbound payload and plain-English failure info."""
    sha = hashlib.sha256(msg.payload_bytes).hexdigest()
    stream_ref = f"{msg.topic or ENTITY_SYNC_INBOUND_TOPIC}:{msg.partition}:{msg.offset}"
    safe_hint = scrub_string_value(remediation_hint) if remediation_hint is not None else None
    safe_payload = scrub_json_dict(payload_json) if payload_json is not None else None
    audit_res = RawEventAudit.received(
        source_system=source_system.strip() or DEFAULT_INBOUND_SOURCE,
        event_type=INBOUND_AUDIT_EVENT_TYPE,
        payload_sha256=sha,
        payload_bytes=len(msg.payload_bytes),
        received_at_utc=now_utc,
        trace_id=trace_id,
        correlation_id=correlation_id,
        request_payload_json=safe_payload,
        source_stream_ref=stream_ref,
        status=status,
        quarantine_reason_code=quarantine_code,
        remediation_hint=safe_hint,
        processed_at_utc=now_utc,
    )
    return audit_res.unwrap() if audit_res.is_ok else None


def build_malformed_json_audit(msg: ReceivedMessage, now_utc: datetime) -> RawEventAudit | None:
    """Quarantine audit for an unreadable non-JSON Kafka entity sync message."""
    return build_inbound_raw_audit(
        msg=msg,
        now_utc=now_utc,
        source_system=DEFAULT_INBOUND_SOURCE,
        status=RawEventStatus.QUARANTINED,
        payload_json={"raw": msg.payload_bytes.decode("utf-8", errors="replace")},
        quarantine_code=EntitySyncErrorCode.INVALID_INBOUND_COMMAND.value,
        remediation_hint=(
            "The incoming entity update was not valid JSON and could not be read. "
            "Check the payload sent by the source app and resend once fixed."
        ),
    )


def build_non_object_audit(msg: ReceivedMessage, now_utc: datetime) -> RawEventAudit | None:
    """Quarantine audit for a valid JSON payload that is not a JSON object."""
    return build_inbound_raw_audit(
        msg=msg,
        now_utc=now_utc,
        source_system=DEFAULT_INBOUND_SOURCE,
        status=RawEventStatus.QUARANTINED,
        payload_json={"raw": msg.payload_bytes.decode("utf-8", errors="replace")},
        quarantine_code=EntitySyncErrorCode.INVALID_INBOUND_COMMAND.value,
        remediation_hint=(
            "The incoming entity update had an unexpected format. "
            "Send a JSON object containing the entity fields and retry."
        ),
    )


__all__ = [
    "DEFAULT_INBOUND_SOURCE",
    "INBOUND_AUDIT_EVENT_TYPE",
    "build_inbound_raw_audit",
    "build_malformed_json_audit",
    "build_non_object_audit",
]
