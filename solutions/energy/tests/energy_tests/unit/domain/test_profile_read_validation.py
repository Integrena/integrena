"""Pure SRP unit tests for bulk HES Profile Read request validation & SHA-256 fingerprinting."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.domain.models import (
    ProfileCommandDestination,
    ProfileReadName,
    ProfileReadPolicyConfig,
    ProfileReadPriority,
    ProfileReadValidationErrorCode,
)
from energy.domain.rules import validate_and_normalize_bulk_profile_request
from seedwork import JsonDict, JsonValue


class _DeleteSentinel:
    pass


_DELETE = _DeleteSentinel()


def _base_body(**overrides: JsonValue | _DeleteSentinel) -> JsonDict:
    body: JsonDict = {
        "requestId": "REQ-2026-0001",
        "requestTimestamp": "2026-10-15T10:00:00",
        "sourceSystem": "ORACLE_MDMS",
        "profileType": "PROFILES",
        "profileName": "DAILY_LOAD_PROFILE",
        "commandTo": "HESDB",
        "priority": "HIGH",
        "startDate": "2026-10-14T00:00:00",
        "endDate": "2026-10-15T00:00:00",
        "expiryTimestamp": "2026-10-15T18:00:00",
        "retryInterval": 15,
        "retryIntervalconfig": "mins",
        "retryCount": "3",
        "devices": [
            {"deviceId": "MTR-1001", "trackingId": "TRK-1"},
            {"deviceId": "MTR-1002", "trackingId": "TRK-2"},
        ],
    }
    for key, val in overrides.items():
        if isinstance(val, _DeleteSentinel):
            body.pop(key, None)
        else:
            body[key] = val
    return body


_POLICY = ProfileReadPolicyConfig(iana_timezone="Asia/Kolkata", max_bulk_devices=5)


@pytest.mark.unit
def test_validation_accepts_hesdb_daily_load_profile() -> None:
    res = validate_and_normalize_bulk_profile_request(_base_body(), policy=_POLICY)
    assert res.is_ok
    req = res.unwrap()
    assert req.request_id == "REQ-2026-0001"
    assert req.catalog_entry.profile_name is ProfileReadName.DAILY_LOAD_PROFILE
    assert req.catalog_entry.destination is ProfileCommandDestination.HESDB
    assert req.priority is ProfileReadPriority.HIGH
    assert req.retry_interval_seconds == 900
    assert req.retry_count_limit == 3
    assert req.start_date_utc == datetime(2026, 10, 13, 18, 30, 0, tzinfo=UTC)
    assert req.end_date_utc == datetime(2026, 10, 14, 18, 30, 0, tzinfo=UTC)
    assert len(req.devices) == 2
    assert len(req.fingerprint_sha256) == 64


@pytest.mark.unit
def test_validation_accepts_live_meter_instant_without_window() -> None:
    body = _base_body(
        profileName="INSTANTANEOUS_PROFILE",
        commandTo="Meter",
        startDate=_DELETE,
        endDate=_DELETE,
    )
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_ok
    req = res.unwrap()
    assert req.start_date_utc is None
    assert req.end_date_utc is None


@pytest.mark.unit
def test_validation_rejects_window_on_live_meter_instant() -> None:
    body = _base_body(profileName="INSTANTANEOUS_PROFILE", commandTo="Meter")
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.UNEXPECTED_DATE_RANGE.value


@pytest.mark.unit
def test_validation_requires_window_on_hesdb_instant() -> None:
    body = _base_body(
        profileName="INSTANTANEOUS_PROFILE",
        commandTo="HESDB",
        startDate=_DELETE,
        endDate=_DELETE,
    )
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_DATE_RANGE.value


@pytest.mark.unit
def test_validation_rejects_inverted_date_range() -> None:
    body = _base_body(startDate="2026-10-15T00:00:00", endDate="2026-10-15T00:00:00")
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_DATE_RANGE.value


@pytest.mark.unit
def test_validation_rejects_wrong_profile_type() -> None:
    res = validate_and_normalize_bulk_profile_request(
        _base_body(profileType="EVENTS"), policy=_POLICY
    )
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_PROFILE_TYPE.value


@pytest.mark.unit
def test_validation_rejects_unknown_profile_name() -> None:
    res = validate_and_normalize_bulk_profile_request(
        _base_body(profileName="UNKNOWN"), policy=_POLICY
    )
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_PROFILE_NAME.value


@pytest.mark.unit
def test_validation_rejects_unknown_command_destination() -> None:
    res = validate_and_normalize_bulk_profile_request(_base_body(commandTo="SAP"), policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_COMMAND_DESTINATION.value


@pytest.mark.unit
def test_validation_rejects_duplicate_tracking_id() -> None:
    body = _base_body(
        devices=[
            {"deviceId": "MTR-1", "trackingId": "TRK-DUP"},
            {"deviceId": "MTR-2", "trackingId": "TRK-DUP"},
        ]
    )
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.DUPLICATE_TRACKING_ID.value


@pytest.mark.unit
def test_validation_rejects_bulk_limit_exceeded_with_payload_too_large() -> None:
    body = _base_body(
        devices=[{"deviceId": f"MTR-{i}", "trackingId": f"TRK-{i}"} for i in range(6)]
    )
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.BULK_LIMIT_EXCEEDED.value


@pytest.mark.unit
def test_validation_rejects_retry_count_above_ceiling() -> None:
    res = validate_and_normalize_bulk_profile_request(_base_body(retryCount="99"), policy=_POLICY)
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_RETRY_CONFIG.value


@pytest.mark.unit
def test_validation_allows_omitted_retry_count_for_time_based_retries() -> None:
    body = _base_body(retryCount=_DELETE, retryInterval=2, retryIntervalconfig="hours")
    res = validate_and_normalize_bulk_profile_request(body, policy=_POLICY)
    assert res.is_ok
    req = res.unwrap()
    assert req.retry_count_limit is None
    assert req.retry_interval_seconds == 7200


@pytest.mark.unit
def test_validation_fingerprint_is_deterministic_ignoring_request_timestamp() -> None:
    r1 = validate_and_normalize_bulk_profile_request(
        _base_body(requestTimestamp="2026-10-15T10:00:00"), policy=_POLICY
    ).unwrap()
    r2 = validate_and_normalize_bulk_profile_request(
        _base_body(requestTimestamp="2026-10-15T10:05:00"), policy=_POLICY
    ).unwrap()
    r3 = validate_and_normalize_bulk_profile_request(
        _base_body(priority="LOW"), policy=_POLICY
    ).unwrap()
    assert r1.fingerprint_sha256 == r2.fingerprint_sha256
    assert r1.fingerprint_sha256 != r3.fingerprint_sha256
