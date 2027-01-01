"""Pure deterministic timezone, retryability, and terminal status rules for HES Profile Reads."""

from __future__ import annotations

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from energy.domain.models.profile_read_enums import (
    ProfileCommandDestination,
    ProfileReadBatchStatus,
    ProfileReadErrorCode,
    ProfileReadValidationErrorCode,
)
from seedwork import DomainError, ErrorCategory, Result, ValidationError

_LOCAL_WIRE_TS_FORMAT = "%Y-%m-%dT%H:%M:%S"


def parse_local_wire_timestamp(
    raw: object,
    *,
    field_name: str,
    iana_timezone: str,
) -> Result[datetime, DomainError]:
    """Parse ``YYYY-MM-DDTHH:mm:ss`` (or offset ISO-8601) into an aware UTC ``datetime``."""
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_TIMESTAMP_FORMAT.value,
                message=f"Field '{field_name}' must be a non-empty ISO-8601 timestamp string.",
                remediation_hint="Use format YYYY-MM-DDTHH:mm:ss (e.g. 2026-10-15T00:00:00).",
            )
        )
    cleaned = raw.strip()
    try:
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    except ValueError:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_TIMESTAMP_FORMAT.value,
                message=f"Field '{field_name}' has invalid timestamp format '{cleaned}'.",
                remediation_hint="Use format YYYY-MM-DDTHH:mm:ss (e.g. 2026-10-15T00:00:00).",
            )
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=ZoneInfo(iana_timezone))
    return Result.ok(parsed.astimezone(UTC))


def format_local_wire_timestamp(dt_utc: datetime, *, iana_timezone: str) -> str:
    """Format an aware UTC ``datetime`` as local ``YYYY-MM-DDTHH:mm:ss`` without offset."""
    return dt_utc.astimezone(ZoneInfo(iana_timezone)).strftime(_LOCAL_WIRE_TS_FORMAT)


def is_profile_read_error_retryable(
    error_code: ProfileReadErrorCode,
    *,
    destination: ProfileCommandDestination,
) -> bool:
    """Classify whether a failed device read attempt may be retried."""
    if error_code in {
        ProfileReadErrorCode.COMMUNICATION_FAILURE,
        ProfileReadErrorCode.METER_RESPONSE_TIMEOUT,
        ProfileReadErrorCode.METER_NOT_REACHABLE,
    }:
        return True
    if error_code is ProfileReadErrorCode.DATA_NOT_AVAILABLE:
        return destination is ProfileCommandDestination.HESDB
    return False


def compute_batch_terminal_status(
    *,
    total_devices: int,
    succeeded_count: int,
    partial_count: int,
    no_data_count: int,
    failed_count: int,
    expired_count: int,
) -> ProfileReadBatchStatus:
    """Derive deterministic terminal batch status from per-device outcome counters."""
    positive = succeeded_count + no_data_count
    if total_devices > 0 and expired_count == total_devices:
        return ProfileReadBatchStatus.EXPIRED
    if total_devices > 0 and failed_count == total_devices:
        return ProfileReadBatchStatus.FAILED
    if failed_count == 0 and expired_count == 0 and partial_count == 0:
        return ProfileReadBatchStatus.COMPLETED
    if positive > 0 or partial_count > 0:
        return ProfileReadBatchStatus.PARTIAL
    return ProfileReadBatchStatus.FAILED


def map_domain_error_to_profile_code(err: DomainError) -> ProfileReadErrorCode:
    """Map a generic platform/connector ``DomainError`` to a canonical MDMS profile error code."""
    try:
        return ProfileReadErrorCode(err.code)
    except ValueError:
        pass
    if err.category is ErrorCategory.NOT_FOUND:
        return ProfileReadErrorCode.DEVICE_NOT_FOUND
    if err.category in (ErrorCategory.AUTHENTICATION, ErrorCategory.AUTHORIZATION):
        return ProfileReadErrorCode.AUTHENTICATION_FAILED
    if err.code.endswith("_TIMEOUT"):
        return ProfileReadErrorCode.METER_RESPONSE_TIMEOUT
    if err.category is ErrorCategory.TRANSIENT:
        return ProfileReadErrorCode.COMMUNICATION_FAILURE
    if err.category is ErrorCategory.VALIDATION:
        return ProfileReadErrorCode.PROFILE_NOT_SUPPORTED
    return ProfileReadErrorCode.INTERNAL_ERROR


__all__ = [
    "compute_batch_terminal_status",
    "format_local_wire_timestamp",
    "is_profile_read_error_retryable",
    "map_domain_error_to_profile_code",
    "parse_local_wire_timestamp",
]
