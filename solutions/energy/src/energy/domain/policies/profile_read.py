"""Energy policy type descriptor for ``energy.profile_read`` registered into Platform Policy Registry."""

from __future__ import annotations

from typing import Final

from energy.domain.models.profile_read import ProfileReadPolicyConfig
from energy.domain.models.profile_read_enums import (
    DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS,
    DEFAULT_MAX_BULK_DEVICES,
    DEFAULT_MAX_RETRY_COUNT,
    DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS,
    DEFAULT_PROFILE_READ_TIMEZONE,
    DEFAULT_RETRY_INTERVAL_MINS,
)
from policies import (
    PolicyFieldSpec,
    PolicyFieldType,
    PolicyRepositoryPort,
    PolicyTypeDescriptor,
)
from seedwork import DomainError, JsonDict, Result

ENERGY_PROFILE_READ_POLICY_TYPE: Final[str] = "energy.profile_read"


async def resolve_profile_read_policy(
    policy_repo: PolicyRepositoryPort | None,
    *,
    policy_key: str,
) -> ProfileReadPolicyConfig:
    """Resolve active ``energy.profile_read`` policy from Platform Policy Registry or defaults."""
    if policy_repo is None:
        return ProfileReadPolicyConfig()
    generic = await policy_repo.get_by_key(policy_key)
    if (
        generic is None
        or generic.policy_type != ENERGY_PROFILE_READ_POLICY_TYPE
        or not generic.is_active
    ):
        return ProfileReadPolicyConfig()
    parsed = ProfileReadPolicyConfig.from_config_dict(generic.config_json)
    return parsed.unwrap() if parsed.is_ok else ProfileReadPolicyConfig()


def _validate_profile_read_config(config: JsonDict) -> Result[JsonDict, DomainError]:
    parsed = ProfileReadPolicyConfig.from_config_dict(config)
    if parsed.is_err:
        return Result.fail(parsed.unwrap_err())
    return Result.ok(parsed.unwrap().to_config_dict())


def build_profile_read_policy_descriptor() -> PolicyTypeDescriptor:
    """Return the typed schema and UI field descriptor for HES On-Demand Profile Reads."""
    default_policy = ProfileReadPolicyConfig()
    return PolicyTypeDescriptor(
        policy_type=ENERGY_PROFILE_READ_POLICY_TYPE,
        display_name="HES On-Demand Profile Read Policy",
        description=(
            "Timezone, retry defaults, bounded attempt timeouts, bulk size ceiling, Kafka "
            "routing, and vendor diagnostic sentinel filtering for HES on-demand profile reads."
        ),
        category="Energy Metering",
        default_config=default_policy.to_config_dict(),
        fields=(
            PolicyFieldSpec(
                key="iana_timezone",
                label="Default Utility Timezone (IANA)",
                field_type=PolicyFieldType.STRING,
                section="General",
                default_value=DEFAULT_PROFILE_READ_TIMEZONE,
                placeholder=DEFAULT_PROFILE_READ_TIMEZONE,
            ),
            PolicyFieldSpec(
                key="default_retry_interval_mins",
                label="Default Retry Interval (Minutes)",
                field_type=PolicyFieldType.INTEGER,
                section="Retry & Timeouts",
                default_value=DEFAULT_RETRY_INTERVAL_MINS,
                min_value=1,
                max_value=1440,
            ),
            PolicyFieldSpec(
                key="max_retry_count",
                label="Maximum Retry Count Ceiling",
                field_type=PolicyFieldType.INTEGER,
                section="Retry & Timeouts",
                default_value=DEFAULT_MAX_RETRY_COUNT,
                min_value=0,
                max_value=100,
            ),
            PolicyFieldSpec(
                key="hesdb_attempt_timeout_seconds",
                label="HESDB Per-Attempt Timeout (Seconds)",
                field_type=PolicyFieldType.INTEGER,
                section="Retry & Timeouts",
                default_value=int(DEFAULT_HESDB_ATTEMPT_TIMEOUT_SECONDS),
                min_value=1,
                max_value=300,
            ),
            PolicyFieldSpec(
                key="meter_attempt_timeout_seconds",
                label="Live Meter Per-Attempt Timeout (Seconds)",
                field_type=PolicyFieldType.INTEGER,
                section="Retry & Timeouts",
                default_value=int(DEFAULT_METER_ATTEMPT_TIMEOUT_SECONDS),
                min_value=1,
                max_value=300,
            ),
            PolicyFieldSpec(
                key="max_bulk_devices",
                label="Max Devices per Bulk Request",
                field_type=PolicyFieldType.INTEGER,
                section="Limits",
                default_value=DEFAULT_MAX_BULK_DEVICES,
                min_value=1,
                max_value=100_000,
            ),
            PolicyFieldSpec(
                key="destination_kafka_connection_slug",
                label="Destination Kafka Connection Slug (Optional)",
                field_type=PolicyFieldType.STRING,
                section="Delivery",
                required=False,
                default_value=None,
            ),
            PolicyFieldSpec(
                key="publish_status_topic",
                label="Publish PROFILE_COMMAND_STATUS Topic",
                field_type=PolicyFieldType.BOOLEAN,
                section="Delivery",
                default_value=False,
            ),
            PolicyFieldSpec(
                key="include_vendor_diagnostic_registers",
                label="Include Vendor Diagnostic Sentinel Registers",
                field_type=PolicyFieldType.BOOLEAN,
                section="OBIS Filtering",
                default_value=False,
            ),
        ),
        validator=_validate_profile_read_config,
    )


__all__ = [
    "ENERGY_PROFILE_READ_POLICY_TYPE",
    "build_profile_read_policy_descriptor",
    "resolve_profile_read_policy",
]
