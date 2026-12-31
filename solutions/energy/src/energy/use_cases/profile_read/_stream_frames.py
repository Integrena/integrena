"""In-memory frame model & UTF-8 JSON decoder for Profile Read Kafka callback micro-batches."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from audit.stream_archive.ports import format_hot_audit_ref
from correlation import WorkflowLink
from energy.domain.models import ProfileReadBatch, ProfileReadCommand
from energy.use_cases.profile_read._callback_loader import (
    ParsedProfileCallback,
    extract_callback_fields,
)
from energy.use_cases.profile_read._callback_transform import TransformedProfileCallback
from pubsub.domain import (
    KAFKA_REPLAY_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    ReceivedMessage,
)
from seedwork import TRACE_ID_PREFIX, generate_id


@dataclass(slots=True)
class ParsedStreamFrame:
    """In-memory per-message correlation & transform context for one Kafka callback micro-batch."""

    msg: ReceivedMessage
    trace_id: str
    inbound_sha256: str
    source_stream_ref: str | None
    replay_id: str | None = None
    is_replay_append: bool = False
    parsed: ParsedProfileCallback | None = None
    quarantine_code: str | None = None
    remediation_hint: str | None = None
    bound_link: WorkflowLink | None = None
    command: ProfileReadCommand | None = None
    batch: ProfileReadBatch | None = None
    transformed: TransformedProfileCallback | None = None
    outbound_bytes: bytes | None = None
    kafka_wf_type: str | None = None


def decode_stream_frame(msg: ReceivedMessage) -> ParsedStreamFrame:
    """Decode raw Kafka bytes into a ``ParsedStreamFrame``, flagging malformed frames for DLQ."""
    hdr_trace = msg.headers.get(KAFKA_TRACE_ID_HEADER, "").strip()
    hdr_replay = msg.headers.get(KAFKA_REPLAY_ID_HEADER, "").strip()
    trace_id = hdr_trace or generate_id(TRACE_ID_PREFIX)
    sha = hashlib.sha256(msg.payload_bytes).hexdigest()
    source_ref = (
        format_hot_audit_ref(topic=msg.topic, partition=msg.partition, offset=msg.offset)
        if msg.partition is not None and msg.offset is not None
        else None
    )
    frame = ParsedStreamFrame(
        msg=msg,
        trace_id=trace_id,
        inbound_sha256=sha,
        source_stream_ref=source_ref,
        replay_id=hdr_replay or None,
    )
    try:
        decoded = json.loads(msg.payload_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        frame.quarantine_code = "INVALID_CALLBACK_JSON"
        frame.remediation_hint = (
            f"HES Kafka callback is not valid UTF-8 JSON ({exc}). "
            "Inspect raw bytes in Quarantine and fix the HES producer serializer."
        )
        return frame
    ext_res = extract_callback_fields(decoded, fallback_vendor=None, bronze_uri=None)
    if ext_res.is_err:
        err = ext_res.unwrap_err()
        frame.quarantine_code = err.code
        frame.remediation_hint = err.remediation_hint or err.message
        return frame
    parsed = ext_res.unwrap()
    if not parsed.hes_job_id or not parsed.vendor:
        frame.quarantine_code = "INVALID_CALLBACK_MISSING_JOB_ID"
        frame.remediation_hint = (
            "Callback JSON is missing required 'hesJobId' or 'vendor'. "
            "Ensure HES includes the correlation job ID returned in the 202 Sync ACK."
        )
        return frame
    frame.parsed = parsed
    return frame


__all__ = ["ParsedStreamFrame", "decode_stream_frame"]
