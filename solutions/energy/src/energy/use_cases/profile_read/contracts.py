"""Temporal-sandbox-safe DTOs, activity constants, and 17-workflow map for HES Profile Reads."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from energy.domain.models.profile_read_enums import DEFAULT_PROFILE_READ_POLICY_KEY
from energy.use_cases.profile_read._workflow_names import (
    PROFILE_READ_CALLBACK_CONSUMER_GROUP,
    PROFILE_READ_CALLBACK_DEFAULT_TOPIC,
    PROFILE_READ_CALLBACK_MAX_BATCH_BYTES,
    PROFILE_READ_CALLBACK_MAX_BATCH_SIZE,
    PROFILE_READ_CALLBACK_MAX_BATCH_WAIT_MS,
    PROFILE_READ_CALLBACK_TRIGGER_NAME,
    PROFILE_READ_KAFKA_RESPONSE_WORKFLOWS,
    PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE,
    PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE,
    PROFILE_READ_STREAM_DIRECT_TASK_QUEUE,
    PROFILE_READ_WEBHOOK_RESPONSE_WORKFLOWS,
    PROFILE_READ_WORKFLOW_BY_USE_CASE,
    WORKFLOW_BILLING_HESDB,
    WORKFLOW_BILLING_HESDB_KAFKA,
    WORKFLOW_BILLING_HESDB_RESPONSE,
    WORKFLOW_BILLING_METER,
    WORKFLOW_BILLING_METER_KAFKA,
    WORKFLOW_BILLING_METER_RESPONSE,
    WORKFLOW_DAILY_LOAD_HESDB,
    WORKFLOW_DAILY_LOAD_HESDB_KAFKA,
    WORKFLOW_DAILY_LOAD_HESDB_RESPONSE,
    WORKFLOW_DAILY_LOAD_METER,
    WORKFLOW_DAILY_LOAD_METER_KAFKA,
    WORKFLOW_DAILY_LOAD_METER_RESPONSE,
    WORKFLOW_DELTA_LOAD_HESDB,
    WORKFLOW_DELTA_LOAD_HESDB_KAFKA,
    WORKFLOW_DELTA_LOAD_HESDB_RESPONSE,
    WORKFLOW_DELTA_LOAD_METER,
    WORKFLOW_DELTA_LOAD_METER_KAFKA,
    WORKFLOW_DELTA_LOAD_METER_RESPONSE,
    WORKFLOW_INSTANTANEOUS_HESDB,
    WORKFLOW_INSTANTANEOUS_HESDB_KAFKA,
    WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE,
    WORKFLOW_INSTANTANEOUS_METER,
    WORKFLOW_INSTANTANEOUS_METER_KAFKA,
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
    resolve_profile_read_kafka_workflow_name,
    resolve_profile_read_response_workflow_name,
    resolve_profile_read_workflow_name,
)


class ProfileReadCallbackOutcome(StrEnum):
    """Structured outcome codes emitted by connected async profile callback workflows."""

    SUCCESS = "SUCCESS"
    PARTIAL_SUCCESS = "PARTIAL_SUCCESS"
    NO_DATA = "NO_DATA"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"
    INVALID_CALLBACK_PAYLOAD = "INVALID_CALLBACK_PAYLOAD"
    INVALID_CALLBACK_MISSING_JOB_ID = "INVALID_CALLBACK_MISSING_JOB_ID"
    NOT_FOUND = "NOT_FOUND"
    DUPLICATE_IGNORED = "DUPLICATE_IGNORED"
    LATE_SUPPRESSED = "LATE_SUPPRESSED"
    COMMAND_NOT_FOUND = "COMMAND_NOT_FOUND"
    BATCH_NOT_FOUND = "BATCH_NOT_FOUND"


ACTIVITY_LOAD_DUE_PROFILE_CHUNK = "energy.profile_read.load_due_chunk"
ACTIVITY_EXECUTE_PROFILE_CHUNK = "energy.profile_read.execute_profile_chunk"
ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES = "energy.profile_read.publish_expired_outcomes"
ACTIVITY_FINALIZE_PROFILE_BATCH = "energy.profile_read.finalize_batch"
ACTIVITY_PROCESS_PROFILE_READ_CALLBACK = "energy.profile_read.process_async_callback"
ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS = "energy.profile_read.sweep_expired_links"

UNBOUND_VENDOR_BUCKET = "__unbound__"
DEFAULT_CHUNK_SIZE = 250
CONTINUE_AS_NEW_ROUND_THRESHOLD = 200


@dataclass(frozen=True)
class ProfileReadBatchWorkflowInput:
    """Compact Claim-Check workflow payload (< 500 bytes)."""

    batch_id: str
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ProfileReadCallbackWorkflowInput:
    """Claim-Check input dispatched by generic Root-1 Webhook ingress (START_WORKFLOW)."""

    raw_event_id: str
    trace_id: str
    correlation_id: str | None = None
    endpoint_slug: str = ""
    event_name: str = ""
    bronze_uri: str | None = None
    connection_id: str | None = None
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ProcessProfileReadCallbackInput:
    """Activity input binding a live HES callback run to its parent Dispatch run."""

    child_workflow_id: str
    child_workflow_type: str
    callback: ProfileReadCallbackWorkflowInput


@dataclass(frozen=True)
class ProcessProfileReadCallbackOutcomeDto:
    """Structured outcome returned by connected async profile callback workflows."""

    outcome: str
    parent_workflow_id: str | None = None
    command_id: str | None = None
    batch_id: str | None = None
    records_published: int = 0


@dataclass(frozen=True)
class ProfileReadExpirySweepInput:
    """Input for bounded 60s expiry sweep claiming overdue WAITING profile read links."""

    limit: int = DEFAULT_CHUNK_SIZE
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ProfileReadExpirySweepOutcomeDto:
    """Outcome counters emitted by one ProfileReadExpirySweepWorkflow pass."""

    claimed_count: int
    expired_published_count: int


@dataclass(frozen=True)
class LoadDueProfileChunkInput:
    batch_id: str
    now_iso_utc: str
    limit: int = DEFAULT_CHUNK_SIZE


@dataclass(frozen=True)
class VendorCommandGroupDto:
    vendor: str
    command_ids: tuple[str, ...]


@dataclass(frozen=True)
class LoadDueProfileChunkResult:
    expired_command_ids: tuple[str, ...]
    vendor_groups: tuple[VendorCommandGroupDto, ...]
    next_wake_iso_utc: str | None
    has_unfinished_commands: bool


@dataclass(frozen=True)
class ExecuteProfileChunkInput:
    batch_id: str
    vendor: str
    command_ids: tuple[str, ...]
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class ExecuteProfileChunkResult:
    processed_count: int
    terminal_count: int
    retry_scheduled_count: int
    awaiting_callback_count: int = 0


@dataclass(frozen=True)
class PublishExpiredOutcomesInput:
    batch_id: str
    command_ids: tuple[str, ...]
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


@dataclass(frozen=True)
class FinalizeProfileBatchInput:
    batch_id: str


@dataclass(frozen=True)
class ProfileReadBatchOutcomeDto:
    batch_id: str
    status: str
    total_devices: int
    succeeded_count: int
    partial_count: int
    no_data_count: int
    failed_count: int
    expired_count: int


__all__ = [
    "ACTIVITY_EXECUTE_PROFILE_CHUNK",
    "ACTIVITY_FINALIZE_PROFILE_BATCH",
    "ACTIVITY_LOAD_DUE_PROFILE_CHUNK",
    "ACTIVITY_PROCESS_PROFILE_READ_CALLBACK",
    "ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES",
    "ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS",
    "CONTINUE_AS_NEW_ROUND_THRESHOLD",
    "DEFAULT_CHUNK_SIZE",
    "PROFILE_READ_CALLBACK_CONSUMER_GROUP",
    "PROFILE_READ_CALLBACK_DEFAULT_TOPIC",
    "PROFILE_READ_CALLBACK_MAX_BATCH_BYTES",
    "PROFILE_READ_CALLBACK_MAX_BATCH_SIZE",
    "PROFILE_READ_CALLBACK_MAX_BATCH_WAIT_MS",
    "PROFILE_READ_CALLBACK_TRIGGER_NAME",
    "PROFILE_READ_KAFKA_RESPONSE_WORKFLOWS",
    "PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE",
    "PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE",
    "PROFILE_READ_STREAM_DIRECT_TASK_QUEUE",
    "PROFILE_READ_WEBHOOK_RESPONSE_WORKFLOWS",
    "PROFILE_READ_WORKFLOW_BY_USE_CASE",
    "UNBOUND_VENDOR_BUCKET",
    "WORKFLOW_BILLING_HESDB",
    "WORKFLOW_BILLING_HESDB_KAFKA",
    "WORKFLOW_BILLING_HESDB_RESPONSE",
    "WORKFLOW_BILLING_METER",
    "WORKFLOW_BILLING_METER_KAFKA",
    "WORKFLOW_BILLING_METER_RESPONSE",
    "WORKFLOW_DAILY_LOAD_HESDB",
    "WORKFLOW_DAILY_LOAD_HESDB_KAFKA",
    "WORKFLOW_DAILY_LOAD_HESDB_RESPONSE",
    "WORKFLOW_DAILY_LOAD_METER",
    "WORKFLOW_DAILY_LOAD_METER_KAFKA",
    "WORKFLOW_DAILY_LOAD_METER_RESPONSE",
    "WORKFLOW_DELTA_LOAD_HESDB",
    "WORKFLOW_DELTA_LOAD_HESDB_KAFKA",
    "WORKFLOW_DELTA_LOAD_HESDB_RESPONSE",
    "WORKFLOW_DELTA_LOAD_METER",
    "WORKFLOW_DELTA_LOAD_METER_KAFKA",
    "WORKFLOW_DELTA_LOAD_METER_RESPONSE",
    "WORKFLOW_INSTANTANEOUS_HESDB",
    "WORKFLOW_INSTANTANEOUS_HESDB_KAFKA",
    "WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE",
    "WORKFLOW_INSTANTANEOUS_METER",
    "WORKFLOW_INSTANTANEOUS_METER_KAFKA",
    "WORKFLOW_INSTANTANEOUS_METER_RESPONSE",
    "WORKFLOW_PROFILE_READ_EXPIRY_SWEEP",
    "ExecuteProfileChunkInput",
    "ExecuteProfileChunkResult",
    "FinalizeProfileBatchInput",
    "LoadDueProfileChunkInput",
    "LoadDueProfileChunkResult",
    "ProcessProfileReadCallbackInput",
    "ProcessProfileReadCallbackOutcomeDto",
    "ProfileReadBatchOutcomeDto",
    "ProfileReadBatchWorkflowInput",
    "ProfileReadCallbackOutcome",
    "ProfileReadCallbackWorkflowInput",
    "ProfileReadExpirySweepInput",
    "ProfileReadExpirySweepOutcomeDto",
    "PublishExpiredOutcomesInput",
    "VendorCommandGroupDto",
    "resolve_profile_read_kafka_workflow_name",
    "resolve_profile_read_response_workflow_name",
    "resolve_profile_read_workflow_name",
]
