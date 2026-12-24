"""Pure Layer-2 contract unit tests for MDMS Profile Read Kafka UTF-8 JSON array serializer."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from energy.domain.models import (
    CanonicalProfileCapture,
    CanonicalRegisterValue,
    ProfileCommandDestination,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadName,
)
from energy.mappers.mdms_profile_kafka.serializer import (
    serialize_profile_outcome_message,
    serialize_profile_status_message,
)

_T_UTC = datetime(2026, 10, 14, 18, 30, 0, tzinfo=UTC)


@pytest.mark.unit
def test_serializer_produces_mdms_json_array_for_success_captures() -> None:
    capture = CanonicalProfileCapture(
        meter_at_utc=_T_UTC,
        values=(
            CanonicalRegisterValue(
                obis_dotted="1.0.1.8.0.255",
                obis_canonical="1-0:1.8.0*255",
                value=150.25,
                unit="kWh",
                captured_at_utc=_T_UTC,
            ),
        ),
    )
    msg = serialize_profile_outcome_message(
        topic="DAILY_LOAD_PROFILE",
        request_id="REQ-1",
        tracking_id="TRK-1",
        device_id="MTR-1001",
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        profile_obis_dotted="1.0.99.2.0.255",
        response_from=ProfileCommandDestination.HESDB,
        status=ProfileReadCommandStatus.SUCCESS,
        hes_datetime_utc=_T_UTC,
        iana_timezone="Asia/Kolkata",
        captures=(capture,),
    )
    decoded = json.loads(msg.payload_bytes.decode("utf-8"))
    assert isinstance(decoded, list)
    assert len(decoded) == 1
    item = decoded[0]
    assert item["requestId"] == "REQ-1"
    assert item["trackingId"] == "TRK-1"
    assert item["deviceId"] == "MTR-1001"
    assert item["profile"] == "DAILY_LOAD_PROFILE"
    assert item["profileObis"] == "1.0.99.2.0.255"
    assert item["responseFrom"] == "HESDB"
    assert item["status"] == "SUCCESS"
    assert item["hesDateTime"] == "2026-10-15T00:00:00"
    assert "error" not in item
    assert item["profileData"] == [
        {
            "meterDateTime": "2026-10-15T00:00:00",
            "values": [
                {
                    "unit": "kWh",
                    "capturedDateTime": "2026-10-15T00:00:00",
                    "value": 150.25,
                    "register": "1.0.1.8.0.255",
                }
            ],
        }
    ]
    assert msg.capture_count == 1
    assert msg.audit_payload_json["topic"] == "DAILY_LOAD_PROFILE"


@pytest.mark.unit
def test_serializer_emits_error_block_on_failed_outcome() -> None:
    msg = serialize_profile_outcome_message(
        topic="INSTANTANEOUS_PROFILE",
        request_id="REQ-2",
        tracking_id="TRK-2",
        device_id="MTR-2002",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        profile_obis_dotted="1.0.94.91.0.255",
        response_from=ProfileCommandDestination.METER,
        status=ProfileReadCommandStatus.FAILED,
        hes_datetime_utc=_T_UTC,
        iana_timezone="UTC",
        error_code=ProfileReadErrorCode.DEVICE_NOT_FOUND.value,
        error_message="No active HES binding.",
    )
    decoded = json.loads(msg.payload_bytes.decode("utf-8"))
    assert decoded[0]["status"] == "FAILED"
    assert decoded[0]["profileData"] == []
    assert decoded[0]["error"] == {
        "code": "DEVICE_NOT_FOUND",
        "message": "No active HES binding.",
    }
    assert msg.capture_count == 0


@pytest.mark.unit
def test_status_serializer_builds_completion_summary_object() -> None:
    raw_bytes, payload = serialize_profile_status_message(
        request_id="REQ-3",
        tracking_id="TRK-3",
        device_id="MTR-3003",
        profile_name=ProfileReadName.BILLING_PROFILE,
        profile_obis_dotted="1.0.98.1.0.255",
        response_from=ProfileCommandDestination.HESDB,
        status=ProfileReadCommandStatus.NO_DATA,
        attempts_used=2,
        records_published=0,
        completed_at_utc=_T_UTC,
        iana_timezone="UTC",
    )
    assert json.loads(raw_bytes.decode("utf-8")) == payload
    assert payload["attemptsUsed"] == 2
    assert payload["recordsPublished"] == 0
    assert payload["status"] == "NO_DATA"
    assert "error" not in payload
