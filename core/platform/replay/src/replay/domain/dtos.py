"""Replay DTOs and audit ledger models (industry-agnostic Layer 1)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from replay.domain.enums import (
    ReplayExecutionEngine,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
)
from seedwork import JsonDict, normalize_optional_utc


def merge_json_override(base: JsonDict | None, override: JsonDict | None) -> JsonDict:
    """Return a shallow copy of ``base`` with non-empty ``override`` keys applied."""
    merged: JsonDict = dict(base) if base is not None else {}
    if override:
        for key, value in override.items():
            merged[key] = value
    return merged


@dataclass(frozen=True, slots=True)
class RawEventReplayRequest:
    """Request to re-inject a captured RawEventAudit payload into its native ingestion path."""

    raw_event_id: str
    source_system: str
    event_type: str
    new_trace_id: str
    parent_trace_id: str
    actor: str
    reason: str
    correlation_id: str | None = None
    request_payload_json: JsonDict | None = None
    bronze_uri: str | None = None
    bronze_byte_offset: int | None = None
    bronze_byte_length: int | None = None
    bronze_codec: str | None = None
    bronze_frame_sha256: str | None = None
    payload_hot_ref: str | None = None
    source_stream_ref: str | None = None
    payload_override: JsonDict | None = None
    replay_id: str | None = None
    tenant_id: str | None = None
    app_slug: str | None = None


@dataclass(frozen=True, slots=True)
class RawEventReplayReceipt:
    """Receipt returned after re-injecting a raw event onto Kafka or Temporal."""

    raw_event_id: str
    new_trace_id: str
    execution_engine: ReplayExecutionEngine
    destination: str


@dataclass(frozen=True, slots=True)
class BulkReplayFilterDTO:
    """Bounded filter selecting failed/quarantined RawEventAudit rows for bulk replay."""

    target_stage: ReplayStage
    source_system: str | None = None
    event_type: str | None = None
    quarantine_reason_code: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    max_records: int = 500
    rate_limit_per_sec: float = 100.0

    def __post_init__(self) -> None:
        if isinstance(self.max_records, bool) or self.max_records < 1 or self.max_records > 1_000:
            raise ValueError("max_records must be an int between 1 and 1000.")
        if isinstance(self.rate_limit_per_sec, bool) or self.rate_limit_per_sec <= 0:
            raise ValueError("rate_limit_per_sec must be > 0.")
        norm_from: datetime | None = None
        if self.from_utc is not None:
            res = normalize_optional_utc(self.from_utc, field_name="from_utc")
            if res.is_err:
                raise ValueError(res.unwrap_err().message)
            norm_from = res.unwrap()
        norm_to: datetime | None = None
        if self.to_utc is not None:
            res = normalize_optional_utc(self.to_utc, field_name="to_utc")
            if res.is_err:
                raise ValueError(res.unwrap_err().message)
            norm_to = res.unwrap()
        if norm_from is not None and norm_to is not None and norm_from > norm_to:
            raise ValueError("from_utc must be <= to_utc.")
        object.__setattr__(self, "from_utc", norm_from)
        object.__setattr__(self, "to_utc", norm_to)


@dataclass(frozen=True, slots=True)
class BulkReplayPreviewResponseDTO:
    """Dry-run blast-radius preview for a filtered bulk raw-event replay."""

    target_stage: ReplayStage
    matched_count: int
    replay_count: int
    sample_event_ids: tuple[str, ...]
    window_start_utc: datetime | None
    window_end_utc: datetime | None
    estimated_duration_seconds: float
    execution_engine: ReplayExecutionEngine


@dataclass(frozen=True, slots=True)
class BulkReplayExecutionResultDTO:
    """Audited outcome of a rate-limited filtered bulk raw-event replay."""

    replay_id: str
    parent_trace_id: str
    target_stage: ReplayStage
    matched_count: int
    dispatched_count: int
    failed_count: int
    execution_engine: ReplayExecutionEngine
    status: ReplayStatus
    initiated_at_utc: datetime
    was_idempotency_hit: bool = False


@dataclass(frozen=True, slots=True)
class ReplayPreviewRequestDTO:
    """Request to compute dry-run side-effects and diff boundaries of a proposed replay."""

    target_id: str
    target_stage: ReplayStage
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    modified_payload: JsonDict | None = None


@dataclass(frozen=True, slots=True)
class ReplayPreviewResponseDTO:
    """Calculated dry-run side-effects and impact summary of a proposed replay."""

    target_id: str
    target_type: ReplayTargetType
    target_stage: ReplayStage
    affected_entity_count: int
    total_record_count: int
    window_start_utc: datetime
    window_end_utc: datetime
    estimated_duration_seconds: float
    will_deliver_to_egress: bool
    requires_idempotency_key: bool


@dataclass(frozen=True, slots=True)
class ExecuteReplayCommandDTO:
    """Command to execute a universal 3-checkpoint surgical replay."""

    target_id: str
    target_stage: ReplayStage
    actor: str
    reason: str
    idempotency_key: str
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    payload_override: JsonDict | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None


@dataclass(frozen=True, slots=True)
class ReplayExecutionResultDTO:
    """Immediate outcome of initiating a surgical replay."""

    replay_id: str
    target_id: str
    target_type: ReplayTargetType
    trace_id: str
    target_stage: ReplayStage
    status: ReplayStatus
    initiated_at_utc: datetime
    was_idempotency_hit: bool = False


@dataclass(kw_only=True)
class ReplayAuditRecord:
    """Standard audit ledger fields for idempotent replay operations."""

    id: str
    idempotency_key: str
    target_type: ReplayTargetType
    target_id: str
    target_stage: ReplayStage
    trace_id: str
    parent_trace_id: str
    actor: str
    reason: str
    payload_sha256: str
    affected_records: int
    status: ReplayStatus
    created_at: datetime
    original_trace_id: str | None = None
    correlation_id: str | None = None
    payload_override: JsonDict | None = None
    error_message: str | None = None
    completed_at: datetime | None = None
