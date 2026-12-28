"""Dry-run blast-radius preview and shared filter/idempotency helpers for bulk raw-event replay."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field

from audit import RawEventAuditQueryPort, RawEventStatus
from replay import (
    BulkReplayExecutionResultDTO,
    BulkReplayFilterDTO,
    BulkReplayPreviewResponseDTO,
    ReplayAuditRecord,
    ReplayExecutionEngine,
    ReplayStage,
    ReplayStatus,
)
from seedwork import DomainError, Result, TransientError, ValidationError

BULK_EXECUTION_ENGINE = ReplayExecutionEngine.KAFKA_STREAM
SAMPLE_ID_LIMIT = 10
MAX_SYNC_BULK_REPLAY_DURATION_SECONDS = 15.0


def statuses_for_bulk_stage(stage: ReplayStage) -> tuple[RawEventStatus, ...]:
    """Return RawEventStatus filters corresponding to INGRESS or QUARANTINE bulk replay."""
    if stage is ReplayStage.QUARANTINE:
        return (RawEventStatus.QUARANTINED, RawEventStatus.FAILED)
    return (
        RawEventStatus.RECEIVED,
        RawEventStatus.NORMALIZED,
        RawEventStatus.QUARANTINED,
        RawEventStatus.FAILED,
    )


def validate_bulk_stage(stage: ReplayStage) -> DomainError | None:
    """Reject unsupported checkpoints for filtered bulk raw-event replay."""
    if stage not in (ReplayStage.INGRESS, ReplayStage.QUARANTINE):
        return ValidationError(
            code="UNSUPPORTED_BULK_REPLAY_STAGE",
            message=f"Bulk raw-event replay supports INGRESS or QUARANTINE (got '{stage.value}').",
            remediation_hint="Select INGRESS or QUARANTINE for filtered bulk raw-event replay.",
        )
    return None


def compute_bulk_filter_sha256(filt: BulkReplayFilterDTO) -> str:
    """Compute canonical SHA-256 fingerprint for idempotency payload verification."""
    canonical = json.dumps(
        {
            "target_stage": filt.target_stage.value,
            "source_system": filt.source_system,
            "event_type": filt.event_type,
            "quarantine_reason_code": filt.quarantine_reason_code,
            "from_utc": filt.from_utc.isoformat() if filt.from_utc else None,
            "to_utc": filt.to_utc.isoformat() if filt.to_utc else None,
            "max_records": filt.max_records,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ExecuteBulkReplayCommand:
    """Audited command for rate-limited filtered bulk RawEventAudit replay."""

    filter: BulkReplayFilterDTO
    actor: str
    reason: str
    idempotency_key: str | None = None
    tenant_id: str | None = None
    app_slug: str | None = None
    audit_metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class AuditedBulkReplayOutcomeDto:
    """Bulk replay execution outcome paired with its immutable operator audit_log ID."""

    result: BulkReplayExecutionResultDTO
    audit_log_id: str


def build_idempotency_hit_outcome(existing: ReplayAuditRecord) -> AuditedBulkReplayOutcomeDto:
    """Build deterministic idempotency-hit outcome honoring prior FAILED status."""
    prior_failed = existing.status is ReplayStatus.FAILED
    return AuditedBulkReplayOutcomeDto(
        result=BulkReplayExecutionResultDTO(
            replay_id=existing.id,
            parent_trace_id=existing.trace_id,
            target_stage=existing.target_stage,
            matched_count=existing.affected_records,
            dispatched_count=0 if prior_failed else existing.affected_records,
            failed_count=existing.affected_records if prior_failed else 0,
            execution_engine=BULK_EXECUTION_ENGINE,
            status=existing.status,
            initiated_at_utc=existing.created_at,
            was_idempotency_hit=True,
        ),
        audit_log_id="idempotency_hit",
    )


class PreviewBulkReplayUseCase:
    """Dry-run blast-radius preview for filtered bulk RawEventAudit replay."""

    def __init__(self, *, raw_event_query: RawEventAuditQueryPort | None) -> None:
        self._raw_events = raw_event_query

    async def execute(
        self, filt: BulkReplayFilterDTO
    ) -> Result[BulkReplayPreviewResponseDTO, DomainError]:
        if (stage_err := validate_bulk_stage(filt.target_stage)) is not None:
            return Result.fail(stage_err)
        if self._raw_events is None:
            return Result.fail(
                TransientError(
                    code="RAW_EVENT_QUERY_UNAVAILABLE",
                    message="RawEventAuditQueryPort is not configured on ApiRuntime.",
                    remediation_hint="Configure DatabaseProviderRawEventRepository at startup.",
                )
            )
        rows, total = await self._raw_events.list_for_replay_filter(
            source_system=filt.source_system,
            event_type=filt.event_type,
            statuses=statuses_for_bulk_stage(filt.target_stage),
            quarantine_reason_code=filt.quarantine_reason_code,
            from_utc=filt.from_utc,
            to_utc=filt.to_utc,
            limit=filt.max_records,
        )
        replay_count = len(rows)
        return Result.ok(
            BulkReplayPreviewResponseDTO(
                target_stage=filt.target_stage,
                matched_count=total,
                replay_count=replay_count,
                sample_event_ids=tuple(r.id for r in rows[:SAMPLE_ID_LIMIT]),
                window_start_utc=rows[0].received_at_utc if rows else filt.from_utc,
                window_end_utc=rows[-1].received_at_utc if rows else filt.to_utc,
                estimated_duration_seconds=round(
                    max(0.1, replay_count / filt.rate_limit_per_sec), 2
                ),
                execution_engine=BULK_EXECUTION_ENGINE,
            )
        )


__all__ = [
    "BULK_EXECUTION_ENGINE",
    "MAX_SYNC_BULK_REPLAY_DURATION_SECONDS",
    "AuditedBulkReplayOutcomeDto",
    "ExecuteBulkReplayCommand",
    "PreviewBulkReplayUseCase",
    "build_idempotency_hit_outcome",
    "compute_bulk_filter_sha256",
    "statuses_for_bulk_stage",
    "validate_bulk_stage",
]
