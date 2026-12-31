"""Typed StrEnums, error codes, and 8-entry declarative catalog for HES On-Demand Profile Reads."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType

from energy.domain.models.obis_catalog import ObisApplicableProfile

PROFILE_READ_WORKFLOW_ID_PREFIX = "profile-read:"
PROFILE_READ_KAFKA_WORKFLOW_SUFFIX = "ProfileKafkaStream"
PROFILE_READ_EXPECTED_TYPE = "PROFILES"
PROFILE_COMMAND_STATUS_TOPIC = "PROFILE_COMMAND_STATUS"
DEFAULT_PROFILE_READ_POLICY_KEY = "profile_read_default"
DEFAULT_PROFILE_READ_TIMEZONE = "Asia/Kolkata"
DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL = "255-255:255.255.255*255"
DEFAULT_MAX_BULK_DEVICES = 10_000
DEFAULT_RETRY_INTERVAL_MINS = 15
DEFAULT_MAX_RETRY_COUNT = 20
DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS = 30.0
DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS = 45.0


class ProfileReadName(StrEnum):
    """Supported on-demand AMI profile names (1:1 with outbound Kafka topics)."""

    INSTANTANEOUS_PROFILE = ObisApplicableProfile.INSTANTANEOUS_PROFILE.value
    DAILY_LOAD_PROFILE = ObisApplicableProfile.DAILY_LOAD_PROFILE.value
    DELTA_LOAD_PROFILE = ObisApplicableProfile.DELTA_LOAD_PROFILE.value
    BILLING_PROFILE = ObisApplicableProfile.BILLING_PROFILE.value


class ProfileCommandDestination(StrEnum):
    """Explicit target destination for an on-demand profile read (no silent fallback)."""

    METER = "Meter"
    HESDB = "HESDB"


class ProfileWindowRequirement(StrEnum):
    """Whether ``startDate``/``endDate`` are required or forbidden for a (profile, destination)."""

    REQUIRED = "REQUIRED"
    FORBIDDEN = "FORBIDDEN"


class ProfileReadPriority(StrEnum):
    """Caller-specified execution priority."""

    LOW = "LOW"
    NORMAL = "NORMAL"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class RetryIntervalUnit(StrEnum):
    """Wire units accepted in ``retryIntervalconfig``."""

    SECS = "secs"
    MINS = "mins"
    HOURS = "hours"

    @property
    def multiplier_seconds(self) -> int:
        if self is RetryIntervalUnit.SECS:
            return 1
        if self is RetryIntervalUnit.MINS:
            return 60
        return 3600


class ProfileReadBatchStatus(StrEnum):
    """Lifecycle state of a bulk profile read batch."""

    RECEIVED = "RECEIVED"
    PROCESSING = "PROCESSING"
    AWAITING_HES_DATA = "AWAITING_HES_DATA"
    COMPLETED = "COMPLETED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


TERMINAL_PROFILE_READ_BATCH_STATUSES: frozenset[ProfileReadBatchStatus] = frozenset(
    {
        ProfileReadBatchStatus.COMPLETED,
        ProfileReadBatchStatus.PARTIAL,
        ProfileReadBatchStatus.FAILED,
        ProfileReadBatchStatus.EXPIRED,
    }
)


class ProfileReadCommandStatus(StrEnum):
    """Per-device execution state machine with crash-recovery DISPATCHING lease and async ACK."""

    PENDING = "PENDING"
    DISPATCHING = "DISPATCHING"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    AWAITING_HES_DATA = "AWAITING_HES_DATA"
    SUCCESS = "SUCCESS"
    PARTIAL_SUCCESS = "PARTIAL_SUCCESS"
    NO_DATA = "NO_DATA"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


TERMINAL_PROFILE_READ_COMMAND_STATUSES: frozenset[ProfileReadCommandStatus] = frozenset(
    {
        ProfileReadCommandStatus.SUCCESS,
        ProfileReadCommandStatus.PARTIAL_SUCCESS,
        ProfileReadCommandStatus.NO_DATA,
        ProfileReadCommandStatus.FAILED,
        ProfileReadCommandStatus.EXPIRED,
    }
)


class ProfileReadValidationErrorCode(StrEnum):
    """Synchronous HTTP 400/409/413/429/503 validation and acceptance error codes."""

    INVALID_REQUEST_BODY = "INVALID_REQUEST_BODY"
    INVALID_PROFILE_TYPE = "INVALID_PROFILE_TYPE"
    INVALID_PROFILE_NAME = "INVALID_PROFILE_NAME"
    INVALID_COMMAND_DESTINATION = "INVALID_COMMAND_DESTINATION"
    INVALID_PRIORITY = "INVALID_PRIORITY"
    INVALID_DATE_RANGE = "INVALID_DATE_RANGE"
    UNEXPECTED_DATE_RANGE = "UNEXPECTED_DATE_RANGE"
    INVALID_TIMESTAMP_FORMAT = "INVALID_TIMESTAMP_FORMAT"
    INVALID_RETRY_CONFIG = "INVALID_RETRY_CONFIG"
    INVALID_PROFILE_READ_POLICY = "INVALID_PROFILE_READ_POLICY"
    EMPTY_DEVICES = "EMPTY_DEVICES"
    DUPLICATE_TRACKING_ID = "DUPLICATE_TRACKING_ID"
    DUPLICATE_REQUEST_ID_CONFLICT = "DUPLICATE_REQUEST_ID_CONFLICT"
    BULK_LIMIT_EXCEEDED = "BULK_LIMIT_EXCEEDED"
    RATE_LIMIT_EXCEEDED = "RATE_LIMIT_EXCEEDED"
    PROFILE_READ_REPO_UNAVAILABLE = "PROFILE_READ_REPO_UNAVAILABLE"
    PROFILE_READ_BATCH_NOT_FOUND = "PROFILE_READ_BATCH_NOT_FOUND"
    PROFILE_READ_COMMAND_NOT_FOUND = "PROFILE_READ_COMMAND_NOT_FOUND"
    TEMPORAL_UNAVAILABLE = "TEMPORAL_UNAVAILABLE"


class ProfileReadErrorCode(StrEnum):
    """Asynchronous per-device error codes published on terminal Kafka outcomes."""

    DEVICE_NOT_FOUND = "DEVICE_NOT_FOUND"
    PROFILE_NOT_SUPPORTED = "PROFILE_NOT_SUPPORTED"
    AUTHENTICATION_FAILED = "AUTHENTICATION_FAILED"
    DATA_NOT_AVAILABLE = "DATA_NOT_AVAILABLE"
    COMMUNICATION_FAILURE = "COMMUNICATION_FAILURE"
    METER_RESPONSE_TIMEOUT = "METER_RESPONSE_TIMEOUT"
    METER_NOT_REACHABLE = "METER_NOT_REACHABLE"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    PARTIAL_DATA_AVAILABLE = "PARTIAL_DATA_AVAILABLE"
    COMMAND_EXPIRED = "COMMAND_EXPIRED"


@dataclass(frozen=True)
class ProfileCatalogEntry:
    """Declarative specification for one (ProfileReadName, ProfileCommandDestination) use case."""

    profile_name: ProfileReadName
    destination: ProfileCommandDestination
    profile_obis_dotted: str
    profile_obis_canonical: str
    kafka_topic: str
    window_requirement: ProfileWindowRequirement


def _entry(
    name: ProfileReadName,
    dest: ProfileCommandDestination,
    dotted: str,
    canonical: str,
    window: ProfileWindowRequirement = ProfileWindowRequirement.REQUIRED,
) -> tuple[tuple[ProfileReadName, ProfileCommandDestination], ProfileCatalogEntry]:
    return (
        (name, dest),
        ProfileCatalogEntry(
            profile_name=name,
            destination=dest,
            profile_obis_dotted=dotted,
            profile_obis_canonical=canonical,
            kafka_topic=name.value,
            window_requirement=window,
        ),
    )


PROFILE_READ_CATALOG: Mapping[
    tuple[ProfileReadName, ProfileCommandDestination], ProfileCatalogEntry
] = MappingProxyType(
    dict(
        (
            _entry(
                ProfileReadName.INSTANTANEOUS_PROFILE,
                ProfileCommandDestination.METER,
                "1.0.94.91.0.255",
                "1-0:94.91.0*255",
                ProfileWindowRequirement.FORBIDDEN,
            ),
            _entry(
                ProfileReadName.INSTANTANEOUS_PROFILE,
                ProfileCommandDestination.HESDB,
                "1.0.94.91.0.255",
                "1-0:94.91.0*255",
            ),
            _entry(
                ProfileReadName.DAILY_LOAD_PROFILE,
                ProfileCommandDestination.METER,
                "1.0.99.2.0.255",
                "1-0:99.2.0*255",
            ),
            _entry(
                ProfileReadName.DAILY_LOAD_PROFILE,
                ProfileCommandDestination.HESDB,
                "1.0.99.2.0.255",
                "1-0:99.2.0*255",
            ),
            _entry(
                ProfileReadName.DELTA_LOAD_PROFILE,
                ProfileCommandDestination.METER,
                "1.0.99.1.0.255",
                "1-0:99.1.0*255",
            ),
            _entry(
                ProfileReadName.DELTA_LOAD_PROFILE,
                ProfileCommandDestination.HESDB,
                "1.0.99.1.0.255",
                "1-0:99.1.0*255",
            ),
            _entry(
                ProfileReadName.BILLING_PROFILE,
                ProfileCommandDestination.METER,
                "1.0.98.1.0.255",
                "1-0:98.1.0*255",
            ),
            _entry(
                ProfileReadName.BILLING_PROFILE,
                ProfileCommandDestination.HESDB,
                "1.0.98.1.0.255",
                "1-0:98.1.0*255",
            ),
        )
    )
)

__all__ = [
    "DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL",
    "DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS",
    "DEFAULT_MAX_BULK_DEVICES",
    "DEFAULT_MAX_RETRY_COUNT",
    "DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS",
    "DEFAULT_PROFILE_READ_POLICY_KEY",
    "DEFAULT_PROFILE_READ_TIMEZONE",
    "DEFAULT_RETRY_INTERVAL_MINS",
    "PROFILE_COMMAND_STATUS_TOPIC",
    "PROFILE_READ_CATALOG",
    "PROFILE_READ_EXPECTED_TYPE",
    "PROFILE_READ_KAFKA_WORKFLOW_SUFFIX",
    "PROFILE_READ_WORKFLOW_ID_PREFIX",
    "TERMINAL_PROFILE_READ_BATCH_STATUSES",
    "TERMINAL_PROFILE_READ_COMMAND_STATUSES",
    "ProfileCatalogEntry",
    "ProfileCommandDestination",
    "ProfileReadBatchStatus",
    "ProfileReadCommandStatus",
    "ProfileReadErrorCode",
    "ProfileReadName",
    "ProfileReadPriority",
    "ProfileReadValidationErrorCode",
    "ProfileWindowRequirement",
    "RetryIntervalUnit",
]
