"""Temporal-sandbox-safe DTOs and activity/workflow constants for HES Profile Reads."""

from __future__ import annotations

from dataclasses import dataclass

from energy.domain.models import DEFAULT_PROFILE_READ_POLICY_KEY

PROFILE_READ_WORKFLOW_NAME = "energy.ProfileReadBatchWorkflow"
ACTIVITY_LOAD_DUE_PROFILE_CHUNK = "energy.profile_read.load_due_chunk"
ACTIVITY_EXECUTE_PROFILE_CHUNK = "energy.profile_read.execute_profile_chunk"
ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES = "energy.profile_read.publish_expired_outcomes"
ACTIVITY_FINALIZE_PROFILE_BATCH = "energy.profile_read.finalize_batch"

UNBOUND_VENDOR_BUCKET = "__unbound__"
DEFAULT_CHUNK_SIZE = 250
CONTINUE_AS_NEW_ROUND_THRESHOLD = 200


@dataclass(frozen=True)
class ProfileReadBatchWorkflowInput:
    """Compact Claim-Check workflow payload (< 500 bytes)."""

    batch_id: str
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY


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
    "ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES",
    "CONTINUE_AS_NEW_ROUND_THRESHOLD",
    "DEFAULT_CHUNK_SIZE",
    "PROFILE_READ_WORKFLOW_NAME",
    "UNBOUND_VENDOR_BUCKET",
    "ExecuteProfileChunkInput",
    "ExecuteProfileChunkResult",
    "FinalizeProfileBatchInput",
    "LoadDueProfileChunkInput",
    "LoadDueProfileChunkResult",
    "ProfileReadBatchOutcomeDto",
    "ProfileReadBatchWorkflowInput",
    "PublishExpiredOutcomesInput",
    "VendorCommandGroupDto",
]
