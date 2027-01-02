"""Pure frozen domain aggregates and policy configuration for HES On-Demand Profile Reads."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from energy.domain.models.profile_read_enums import (
    DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS,
    DEFAULT_MAX_BULK_DEVICES,
    DEFAULT_MAX_RETRY_COUNT,
    DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS,
    DEFAULT_PROFILE_READ_TIMEZONE,
    DEFAULT_RETRY_INTERVAL_MINS,
    TERMINAL_PROFILE_READ_BATCH_STATUSES,
    TERMINAL_PROFILE_READ_COMMAND_STATUSES,
    ProfileCommandDestination,
    ProfileReadBatchStatus,
    ProfileReadCommandStatus,
    ProfileReadName,
    ProfileReadPriority,
    ProfileReadValidationErrorCode,
)
from seedwork import DomainError, JsonDict, JsonPrimitive, Result, ValidationError


@dataclass(frozen=True)
class ProfileReadDeviceTarget:
    """One requested device + caller trackingId inside a bulk profile read."""

    device_id: str
    tracking_id: str


@dataclass(frozen=True)
class ProfileReadBatch:
    """Control-plane aggregate tracking one accepted bulk profile read request."""

    id: str
    source_system: str
    request_id: str
    request_fingerprint_sha256: str
    key_reference: str | None
    profile_name: ProfileReadName
    profile_obis: str
    command_to: ProfileCommandDestination
    priority: ProfileReadPriority
    start_date_utc: datetime | None
    end_date_utc: datetime | None
    expiry_at_utc: datetime | None
    retry_count_limit: int | None
    retry_interval_seconds: int
    total_devices: int
    succeeded_count: int
    partial_count: int
    no_data_count: int
    failed_count: int
    expired_count: int
    status: ProfileReadBatchStatus
    temporal_workflow_id: str
    raw_event_id: str | None
    ack_timestamp_utc: datetime
    created_at_utc: datetime
    trace_id: str | None = None
    completed_at_utc: datetime | None = None

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_PROFILE_READ_BATCH_STATUSES


@dataclass(frozen=True)
class ProfileReadCommand:
    """Per-device execution control-plane row (zero meter reading values stored in Postgres)."""

    id: str
    batch_id: str
    device_id: str
    tracking_id: str
    status: ProfileReadCommandStatus
    attempts_used: int
    next_attempt_at_utc: datetime | None
    dispatch_lease_expires_at_utc: datetime | None
    hes_vendor: str | None
    hes_connection_id: str | None
    bronze_uri: str | None
    delivery_ledger_id: str | None
    status_delivery_ledger_id: str | None
    records_published: int
    error_code: str | None
    error_message: str | None
    execution_started_at_utc: datetime | None
    completed_at_utc: datetime | None
    updated_at_utc: datetime
    hes_job_id: str | None = None

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_PROFILE_READ_COMMAND_STATUSES


@dataclass(frozen=True)
class CanonicalRegisterValue:
    """One normalized OBIS register reading inside a canonical profile capture."""

    obis_dotted: str
    obis_canonical: str
    value: JsonPrimitive
    unit: str
    captured_at_utc: datetime


@dataclass(frozen=True)
class CanonicalProfileCapture:
    """One timestamped meter capture containing normalized OBIS register values."""

    meter_at_utc: datetime
    values: tuple[CanonicalRegisterValue, ...]


@dataclass(frozen=True)
class ProfileReadPolicyConfig:
    """Runtime policy configuration for ``energy.profile_read`` stored in Platform Policy Registry."""

    iana_timezone: str = DEFAULT_PROFILE_READ_TIMEZONE
    default_retry_interval_mins: int = DEFAULT_RETRY_INTERVAL_MINS
    max_retry_count: int = DEFAULT_MAX_RETRY_COUNT
    hesdb_attempt_timeout_seconds: float = DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS
    meter_attempt_timeout_seconds: float = DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS
    max_bulk_devices: int = DEFAULT_MAX_BULK_DEVICES
    destination_kafka_connection_slug: str | None = None
    publish_status_topic: bool = False
    include_vendor_diagnostic_registers: bool = False

    def to_config_dict(self) -> JsonDict:
        return {
            "iana_timezone": self.iana_timezone,
            "default_retry_interval_mins": self.default_retry_interval_mins,
            "max_retry_count": self.max_retry_count,
            "hesdb_attempt_timeout_seconds": self.hesdb_attempt_timeout_seconds,
            "meter_attempt_timeout_seconds": self.meter_attempt_timeout_seconds,
            "max_bulk_devices": self.max_bulk_devices,
            "destination_kafka_connection_slug": self.destination_kafka_connection_slug,
            "publish_status_topic": self.publish_status_topic,
            "include_vendor_diagnostic_registers": self.include_vendor_diagnostic_registers,
        }

    @classmethod
    def from_config_dict(cls, config: JsonDict) -> Result[ProfileReadPolicyConfig, DomainError]:
        raw_tz = str(config.get("iana_timezone", DEFAULT_PROFILE_READ_TIMEZONE)).strip()
        try:
            ZoneInfo(raw_tz)
        except ZoneInfoNotFoundError:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_PROFILE_READ_POLICY.value,
                    message=f"Unknown IANA timezone '{raw_tz}'.",
                    remediation_hint="Provide a valid IANA timezone such as 'Asia/Kolkata' or 'UTC'.",
                )
            )
        try:
            retry_mins = int(
                str(config.get("default_retry_interval_mins", DEFAULT_RETRY_INTERVAL_MINS))
            )
            max_retries = int(str(config.get("max_retry_count", DEFAULT_MAX_RETRY_COUNT)))
            hesdb_t = float(
                str(
                    config.get(
                        "hesdb_attempt_timeout_seconds", DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS
                    )
                )
            )
            meter_t = float(
                str(
                    config.get(
                        "meter_attempt_timeout_seconds", DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS
                    )
                )
            )
            max_bulk = int(str(config.get("max_bulk_devices", DEFAULT_MAX_BULK_DEVICES)))
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_PROFILE_READ_POLICY.value,
                    message=f"Numeric profile read policy field is invalid: {exc}",
                    remediation_hint="Verify numeric timeout, retry, and bulk-size fields.",
                )
            )
        if retry_mins < 1 or max_retries < 0 or hesdb_t <= 0 or meter_t <= 0 or max_bulk < 1:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_PROFILE_READ_POLICY.value,
                    message="Profile read policy timeouts, interval, and bulk cap must be positive.",
                    remediation_hint="Provide positive values for interval, timeouts, and max_bulk_devices.",
                )
            )
        raw_slug = config.get("destination_kafka_connection_slug")
        clean_slug = raw_slug.strip() if isinstance(raw_slug, str) and raw_slug.strip() else None
        return Result.ok(
            cls(
                iana_timezone=raw_tz,
                default_retry_interval_mins=retry_mins,
                max_retry_count=max_retries,
                hesdb_attempt_timeout_seconds=hesdb_t,
                meter_attempt_timeout_seconds=meter_t,
                max_bulk_devices=max_bulk,
                destination_kafka_connection_slug=clean_slug,
                publish_status_topic=bool(config.get("publish_status_topic", False)),
                include_vendor_diagnostic_registers=bool(
                    config.get("include_vendor_diagnostic_registers", False)
                ),
            )
        )


__all__ = [
    "CanonicalProfileCapture",
    "CanonicalRegisterValue",
    "ProfileReadBatch",
    "ProfileReadCommand",
    "ProfileReadDeviceTarget",
    "ProfileReadPolicyConfig",
]
