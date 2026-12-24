"""Pure zero-I/O serializer producing MDMS UTF-8 JSON array messages for Profile Read Kafka topics."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from energy.domain.models import (
    CanonicalProfileCapture,
    ProfileCommandDestination,
    ProfileReadCommandStatus,
    ProfileReadName,
)
from energy.domain.rules import format_local_wire_timestamp
from seedwork import JsonDict, JsonValue


@dataclass(frozen=True)
class SerializedProfileKafkaMessage:
    """Serialized wire UTF-8 JSON array bytes plus ``JsonDict`` audit wrapper for Delivery Ledger."""

    payload_bytes: bytes
    audit_payload_json: JsonDict
    capture_count: int


def serialize_profile_outcome_message(
    *,
    topic: str,
    request_id: str,
    tracking_id: str,
    device_id: str,
    profile_name: ProfileReadName,
    profile_obis_dotted: str,
    response_from: ProfileCommandDestination,
    status: ProfileReadCommandStatus,
    hes_datetime_utc: datetime,
    iana_timezone: str,
    captures: Sequence[CanonicalProfileCapture] = (),
    error_code: str | None = None,
    error_message: str | None = None,
) -> SerializedProfileKafkaMessage:
    """Build the exact MDMS UTF-8 JSON array payload ``[ { ... } ]`` and ``JsonDict`` audit wrapper."""
    profile_data: list[JsonValue] = []
    for capture in captures:
        values_list: list[JsonValue] = [
            {
                "unit": reg.unit,
                "capturedDateTime": format_local_wire_timestamp(
                    reg.captured_at_utc, iana_timezone=iana_timezone
                ),
                "value": reg.value,
                "register": reg.obis_dotted,
            }
            for reg in capture.values
        ]
        profile_data.append(
            {
                "meterDateTime": format_local_wire_timestamp(
                    capture.meter_at_utc, iana_timezone=iana_timezone
                ),
                "values": values_list,
            }
        )

    element: JsonDict = {
        "requestId": request_id,
        "trackingId": tracking_id,
        "deviceId": device_id,
        "profile": profile_name.value,
        "profileObis": profile_obis_dotted,
        "responseFrom": response_from.value,
        "status": status.value,
        "hesDateTime": format_local_wire_timestamp(hes_datetime_utc, iana_timezone=iana_timezone),
        "profileData": profile_data,
    }
    if error_code is not None:
        element["error"] = {
            "code": error_code,
            "message": error_message or error_code,
        }

    wire_array: list[JsonValue] = [element]
    payload_bytes = json.dumps(wire_array, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )
    audit_wrapper: JsonDict = {
        "topic": topic,
        "key": device_id,
        "items": wire_array,
    }
    return SerializedProfileKafkaMessage(
        payload_bytes=payload_bytes,
        audit_payload_json=audit_wrapper,
        capture_count=len(captures),
    )


def serialize_profile_status_message(
    *,
    request_id: str,
    tracking_id: str,
    device_id: str,
    profile_name: ProfileReadName,
    profile_obis_dotted: str,
    response_from: ProfileCommandDestination,
    status: ProfileReadCommandStatus,
    attempts_used: int,
    records_published: int,
    completed_at_utc: datetime,
    iana_timezone: str,
    error_code: str | None = None,
    error_message: str | None = None,
) -> tuple[bytes, JsonDict]:
    """Serialize optional ``PROFILE_COMMAND_STATUS`` completion summary JSON object."""
    payload: JsonDict = {
        "requestId": request_id,
        "trackingId": tracking_id,
        "deviceId": device_id,
        "profile": profile_name.value,
        "profileObis": profile_obis_dotted,
        "responseFrom": response_from.value,
        "status": status.value,
        "attemptsUsed": attempts_used,
        "recordsPublished": records_published,
        "completedAt": format_local_wire_timestamp(completed_at_utc, iana_timezone=iana_timezone),
    }
    if error_code is not None:
        payload["error"] = {
            "code": error_code,
            "message": error_message or error_code,
        }
    return (
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        payload,
    )


__all__ = [
    "SerializedProfileKafkaMessage",
    "serialize_profile_outcome_message",
    "serialize_profile_status_message",
]
