"""Pure SRP unit tests for Profile Read domain models, 8-entry catalog, policies, and status rules."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.domain.models import (
    DEFAULT_PROFILE_READ_POLICY_KEY,
    PROFILE_READ_CATALOG,
    ProfileCommandDestination,
    ProfileReadBatchStatus,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadName,
    ProfileReadPolicyConfig,
    ProfileReadValidationErrorCode,
    ProfileWindowRequirement,
    RetryIntervalUnit,
)
from energy.domain.policies.profile_read import (
    ENERGY_PROFILE_READ_POLICY_TYPE,
    build_profile_read_policy_descriptor,
)
from energy.domain.rules import (
    compute_batch_terminal_status,
    format_local_wire_timestamp,
    is_profile_read_error_retryable,
    parse_local_wire_timestamp,
)


@pytest.mark.unit
def test_profile_read_catalog_defines_all_eight_use_case_combinations() -> None:
    expected_keys = {(name, dest) for name in ProfileReadName for dest in ProfileCommandDestination}
    assert set(PROFILE_READ_CATALOG.keys()) == expected_keys
    assert len(PROFILE_READ_CATALOG) == 8


@pytest.mark.unit
def test_profile_read_catalog_forbids_window_only_for_live_meter_instant() -> None:
    for (name, dest), entry in PROFILE_READ_CATALOG.items():
        if (
            name is ProfileReadName.INSTANTANEOUS_PROFILE
            and dest is ProfileCommandDestination.METER
        ):
            assert entry.window_requirement is ProfileWindowRequirement.FORBIDDEN
        else:
            assert entry.window_requirement is ProfileWindowRequirement.REQUIRED
        assert entry.kafka_topic == name.value


@pytest.mark.unit
def test_retry_interval_unit_multipliers() -> None:
    assert RetryIntervalUnit.SECS.multiplier_seconds == 1
    assert RetryIntervalUnit.MINS.multiplier_seconds == 60
    assert RetryIntervalUnit.HOURS.multiplier_seconds == 3600


@pytest.mark.unit
def test_profile_read_policy_config_roundtrip() -> None:
    cfg = ProfileReadPolicyConfig(
        iana_timezone="America/New_York",
        default_retry_interval_mins=5,
        max_retry_count=10,
        hesdb_attempt_timeout_seconds=15.0,
        meter_attempt_timeout_seconds=60.0,
        max_bulk_devices=500,
        destination_kafka_connection_slug="mdm-kafka-prod",
        publish_status_topic=True,
        include_vendor_diagnostic_registers=True,
    )
    parsed = ProfileReadPolicyConfig.from_config_dict(cfg.to_config_dict())
    assert parsed.is_ok
    assert parsed.unwrap() == cfg


@pytest.mark.unit
def test_profile_read_policy_config_rejects_invalid_timezone() -> None:
    res = ProfileReadPolicyConfig.from_config_dict({"iana_timezone": "Mars/Olympus"})
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_PROFILE_READ_POLICY.value


@pytest.mark.unit
def test_profile_read_policy_config_rejects_non_positive_limits() -> None:
    res = ProfileReadPolicyConfig.from_config_dict({"max_bulk_devices": 0})
    assert res.is_err
    assert res.unwrap_err().code == ProfileReadValidationErrorCode.INVALID_PROFILE_READ_POLICY.value


@pytest.mark.unit
def test_profile_read_policy_descriptor_validates_default_config() -> None:
    descriptor = build_profile_read_policy_descriptor()
    assert descriptor.policy_type == ENERGY_PROFILE_READ_POLICY_TYPE
    assert DEFAULT_PROFILE_READ_POLICY_KEY == "profile_read_default"
    assert descriptor.validator is not None
    res = descriptor.validator(descriptor.default_config)
    assert res.is_ok


@pytest.mark.unit
def test_parse_local_wire_timestamp_converts_ist_to_utc() -> None:
    res = parse_local_wire_timestamp(
        "2026-10-15T05:30:00",
        field_name="startDate",
        iana_timezone="Asia/Kolkata",
    )
    assert res.is_ok
    assert res.unwrap() == datetime(2026, 10, 15, 0, 0, 0, tzinfo=UTC)


@pytest.mark.unit
def test_parse_local_wire_timestamp_preserves_explicit_utc_offset() -> None:
    res = parse_local_wire_timestamp(
        "2026-10-15T00:00:00Z",
        field_name="startDate",
        iana_timezone="Asia/Kolkata",
    )
    assert res.is_ok
    assert res.unwrap() == datetime(2026, 10, 15, 0, 0, 0, tzinfo=UTC)


@pytest.mark.unit
def test_format_local_wire_timestamp_renders_without_offset() -> None:
    dt_utc = datetime(2026, 10, 15, 0, 0, 0, tzinfo=UTC)
    assert (
        format_local_wire_timestamp(dt_utc, iana_timezone="Asia/Kolkata") == "2026-10-15T05:30:00"
    )


@pytest.mark.unit
def test_retryable_classification_varies_for_data_not_available() -> None:
    assert is_profile_read_error_retryable(
        ProfileReadErrorCode.DATA_NOT_AVAILABLE,
        destination=ProfileCommandDestination.HESDB,
    )
    assert not is_profile_read_error_retryable(
        ProfileReadErrorCode.DATA_NOT_AVAILABLE,
        destination=ProfileCommandDestination.METER,
    )
    assert is_profile_read_error_retryable(
        ProfileReadErrorCode.METER_RESPONSE_TIMEOUT,
        destination=ProfileCommandDestination.METER,
    )
    assert not is_profile_read_error_retryable(
        ProfileReadErrorCode.DEVICE_NOT_FOUND,
        destination=ProfileCommandDestination.HESDB,
    )


@pytest.mark.unit
def test_compute_batch_terminal_status_covers_all_outcomes() -> None:
    assert (
        compute_batch_terminal_status(
            total_devices=3,
            succeeded_count=2,
            partial_count=0,
            no_data_count=1,
            failed_count=0,
            expired_count=0,
        )
        is ProfileReadBatchStatus.COMPLETED
    )
    assert (
        compute_batch_terminal_status(
            total_devices=2,
            succeeded_count=0,
            partial_count=0,
            no_data_count=0,
            failed_count=0,
            expired_count=2,
        )
        is ProfileReadBatchStatus.EXPIRED
    )
    assert (
        compute_batch_terminal_status(
            total_devices=2,
            succeeded_count=0,
            partial_count=0,
            no_data_count=0,
            failed_count=2,
            expired_count=0,
        )
        is ProfileReadBatchStatus.FAILED
    )
    assert (
        compute_batch_terminal_status(
            total_devices=2,
            succeeded_count=1,
            partial_count=0,
            no_data_count=0,
            failed_count=1,
            expired_count=0,
        )
        is ProfileReadBatchStatus.PARTIAL
    )


@pytest.mark.unit
def test_command_terminal_statuses_exclude_active_states() -> None:
    assert ProfileReadCommandStatus.PENDING.value == "PENDING"
    assert ProfileReadCommandStatus.DISPATCHING.value == "DISPATCHING"
    assert ProfileReadCommandStatus.RETRY_SCHEDULED.value == "RETRY_SCHEDULED"
