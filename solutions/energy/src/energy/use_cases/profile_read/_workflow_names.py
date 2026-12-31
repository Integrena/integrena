"""Temporal-sandbox-safe workflow name constants and lookup maps for HES Profile Reads."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from energy.domain.models.profile_read_enums import (
    ProfileCommandDestination,
    ProfileReadName,
)

WORKFLOW_INSTANTANEOUS_HESDB = "energy.InstantaneousHesdbProfileReadWorkflow"
WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE = "energy.InstantaneousHesdbProfileResponseWorkflow"
WORKFLOW_INSTANTANEOUS_METER = "energy.InstantaneousMeterProfileReadWorkflow"
WORKFLOW_INSTANTANEOUS_METER_RESPONSE = "energy.InstantaneousMeterProfileResponseWorkflow"
WORKFLOW_DAILY_LOAD_HESDB = "energy.DailyLoadHesdbProfileReadWorkflow"
WORKFLOW_DAILY_LOAD_HESDB_RESPONSE = "energy.DailyLoadHesdbProfileResponseWorkflow"
WORKFLOW_DAILY_LOAD_METER = "energy.DailyLoadMeterProfileReadWorkflow"
WORKFLOW_DAILY_LOAD_METER_RESPONSE = "energy.DailyLoadMeterProfileResponseWorkflow"
WORKFLOW_DELTA_LOAD_HESDB = "energy.DeltaLoadHesdbProfileReadWorkflow"
WORKFLOW_DELTA_LOAD_HESDB_RESPONSE = "energy.DeltaLoadHesdbProfileResponseWorkflow"
WORKFLOW_DELTA_LOAD_METER = "energy.DeltaLoadMeterProfileReadWorkflow"
WORKFLOW_DELTA_LOAD_METER_RESPONSE = "energy.DeltaLoadMeterProfileResponseWorkflow"
WORKFLOW_BILLING_HESDB = "energy.BillingHesdbProfileReadWorkflow"
WORKFLOW_BILLING_HESDB_RESPONSE = "energy.BillingHesdbProfileResponseWorkflow"
WORKFLOW_BILLING_METER = "energy.BillingMeterProfileReadWorkflow"
WORKFLOW_BILLING_METER_RESPONSE = "energy.BillingMeterProfileResponseWorkflow"
WORKFLOW_PROFILE_READ_EXPIRY_SWEEP = "energy.ProfileReadExpirySweepWorkflow"

WORKFLOW_INSTANTANEOUS_HESDB_KAFKA = "energy.InstantaneousHesdbProfileKafkaStream"
WORKFLOW_INSTANTANEOUS_METER_KAFKA = "energy.InstantaneousMeterProfileKafkaStream"
WORKFLOW_DAILY_LOAD_HESDB_KAFKA = "energy.DailyLoadHesdbProfileKafkaStream"
WORKFLOW_DAILY_LOAD_METER_KAFKA = "energy.DailyLoadMeterProfileKafkaStream"
WORKFLOW_DELTA_LOAD_HESDB_KAFKA = "energy.DeltaLoadHesdbProfileKafkaStream"
WORKFLOW_DELTA_LOAD_METER_KAFKA = "energy.DeltaLoadMeterProfileKafkaStream"
WORKFLOW_BILLING_HESDB_KAFKA = "energy.BillingHesdbProfileKafkaStream"
WORKFLOW_BILLING_METER_KAFKA = "energy.BillingMeterProfileKafkaStream"

PROFILE_READ_CALLBACK_TRIGGER_NAME = "energy_profile_read_callbacks"
PROFILE_READ_CALLBACK_DEFAULT_TOPIC = "hes.profile_read.responses"
PROFILE_READ_CALLBACK_CONSUMER_GROUP = "integrena.energy.profile_read.callbacks"
PROFILE_READ_CALLBACK_MAX_BATCH_SIZE = 2_000
PROFILE_READ_CALLBACK_MAX_BATCH_BYTES = 4 * 1024 * 1024
PROFILE_READ_CALLBACK_MAX_BATCH_WAIT_MS = 100
PROFILE_READ_STREAM_DIRECT_TASK_QUEUE = "stream-direct"

PROFILE_READ_WORKFLOW_BY_USE_CASE: Mapping[
    tuple[ProfileReadName, ProfileCommandDestination], str
] = MappingProxyType(
    {
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_INSTANTANEOUS_HESDB,
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_INSTANTANEOUS_METER,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_DAILY_LOAD_HESDB,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_DAILY_LOAD_METER,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_DELTA_LOAD_HESDB,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_DELTA_LOAD_METER,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_BILLING_HESDB,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_BILLING_METER,
    }
)

PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE: Mapping[
    tuple[ProfileReadName, ProfileCommandDestination], str
] = MappingProxyType(
    {
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE,
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_DAILY_LOAD_HESDB_RESPONSE,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_DAILY_LOAD_METER_RESPONSE,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_DELTA_LOAD_HESDB_RESPONSE,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_DELTA_LOAD_METER_RESPONSE,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_BILLING_HESDB_RESPONSE,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_BILLING_METER_RESPONSE,
    }
)

PROFILE_READ_WEBHOOK_RESPONSE_WORKFLOWS: frozenset[str] = frozenset(
    PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE.values()
)

PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE: Mapping[
    tuple[ProfileReadName, ProfileCommandDestination], str
] = MappingProxyType(
    {
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_INSTANTANEOUS_HESDB_KAFKA,
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_INSTANTANEOUS_METER_KAFKA,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_DAILY_LOAD_HESDB_KAFKA,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_DAILY_LOAD_METER_KAFKA,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_DELTA_LOAD_HESDB_KAFKA,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_DELTA_LOAD_METER_KAFKA,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.HESDB,
        ): WORKFLOW_BILLING_HESDB_KAFKA,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.METER,
        ): WORKFLOW_BILLING_METER_KAFKA,
    }
)

PROFILE_READ_KAFKA_RESPONSE_WORKFLOWS: frozenset[str] = frozenset(
    PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE.values()
)


def resolve_profile_read_kafka_workflow_name(
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
) -> str:
    """Resolve the exact Step-2 Kafka Stream Direct workflow type for a (profile, destination)."""
    return PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE[(profile_name, destination)]


def resolve_profile_read_workflow_name(
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
) -> str:
    """Resolve the exact Step-1 Dispatch Temporal workflow type for a (profile, destination)."""
    return PROFILE_READ_WORKFLOW_BY_USE_CASE[(profile_name, destination)]


def resolve_profile_read_response_workflow_name(
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
) -> str:
    """Resolve the exact Step-2 Response Temporal workflow type for a (profile, destination)."""
    return PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE[(profile_name, destination)]
