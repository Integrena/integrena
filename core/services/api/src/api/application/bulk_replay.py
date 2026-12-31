"""Application use case for rate-limited filtered bulk RawEventAudit replay (zero Temporal runs)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime

import structlog

from api.application._bulk_replay_preview import (
    BULK_EXECUTION_ENGINE,
    MAX_SYNC_BULK_REPLAY_DURATION_SECONDS,
    AuditedBulkReplayOutcomeDto,
    ExecuteBulkReplayCommand,
    PreviewBulkReplayUseCase,
    build_idempotency_hit_outcome,
    compute_bulk_filter_sha256,
    statuses_for_bulk_stage,
    validate_bulk_stage,
)
from api.ports import PlatformOpsStorePort
from audit import OperatorAuditEntry, PlatformAuditAction, RawEventAuditQueryPort
from replay import (
    REPLAY_ID_PREFIX,
    BulkReplayExecutionResultDTO,
    RawEventReplayDispatcherPort,
    RawEventReplayRequest,
    ReplayAuditRecord,
    ReplayLedgerRepositoryPort,
    ReplayStatus,
    ReplayTargetType,
)
from seedwork import (
    TRACE_ID_PREFIX,
    ConflictError,
    DomainError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
    utc_now,
)

logger = structlog.get_logger(__name__)


class ExecuteBulkReplayUseCase:
    """Audited, rate-limited filtered bulk RawEventAudit replay directly onto Kafka."""

    def __init__(
        self,
        *,
        ops_store: PlatformOpsStorePort,
        raw_event_query: RawEventAuditQueryPort | None,
        raw_event_replayer: RawEventReplayDispatcherPort | None,
        replay_ledger: ReplayLedgerRepositoryPort | None,
        clock: Callable[[], datetime] = utc_now,
        sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._ops_store = ops_store
        self._raw_events = raw_event_query
        self._replayer = raw_event_replayer
        self._ledger = replay_ledger
        self._clock = clock
        self._sleeper = sleeper

    @staticmethod
    def _conflict_error(idem_key: str) -> ConflictError:
        return ConflictError(
            code="REPLAY_IDEMPOTENCY_CONFLICT",
            message=f"Idempotency key '{idem_key}' was already used with a different filter.",
            remediation_hint="Generate a fresh idempotency key for a modified filter.",
        )

    async def execute(
        self, command: ExecuteBulkReplayCommand
    ) -> Result[AuditedBulkReplayOutcomeDto, DomainError]:
        if not command.reason.strip():
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="A non-empty audit reason is required for bulk replay.",
                    remediation_hint="Supply an incident ticket or justification in 'reason'.",
                )
            )
        if (stage_err := validate_bulk_stage(command.filter.target_stage)) is not None:
            return Result.fail(stage_err)
        if self._raw_events is None or self._replayer is None or self._ledger is None:
            return Result.fail(
                TransientError(
                    code="BULK_REPLAY_UNAVAILABLE",
                    message="Bulk raw-event replay dependencies are not configured on ApiRuntime.",
                    remediation_hint="Wire raw_event_query, raw_event_replayer, and replay_ledger.",
                )
            )

        filt = command.filter
        payload_sha = compute_bulk_filter_sha256(filt)
        idem_key = (
            command.idempotency_key.strip()
            if command.idempotency_key and command.idempotency_key.strip()
            else f"bulk-replay:{filt.target_stage.value}:{generate_id(REPLAY_ID_PREFIX)}"
        )
        if (existing := await self._ledger.get_by_idempotency_key(idem_key)) is not None:
            if existing.payload_sha256 != payload_sha:
                return Result.fail(self._conflict_error(idem_key))
            return Result.ok(build_idempotency_hit_outcome(existing))

        rows, total = await self._raw_events.list_for_replay_filter(
            source_system=filt.source_system,
            event_type=filt.event_type,
            statuses=statuses_for_bulk_stage(filt.target_stage),
            quarantine_reason_code=filt.quarantine_reason_code,
            from_utc=filt.from_utc,
            to_utc=filt.to_utc,
            limit=filt.max_records,
        )
        est_seconds = (len(rows) - 1) / filt.rate_limit_per_sec if len(rows) > 1 else 0.0
        if est_seconds > MAX_SYNC_BULK_REPLAY_DURATION_SECONDS:
            return Result.fail(
                ValidationError(
                    code="BULK_REPLAY_DURATION_EXCEEDS_LIMIT",
                    message=(
                        f"Estimated dispatch time ({est_seconds:.1f}s for {len(rows)} events) "
                        f"exceeds the {MAX_SYNC_BULK_REPLAY_DURATION_SECONDS:.0f}s request budget."
                    ),
                    remediation_hint="Increase rate_limit_per_sec or narrow max_records/window.",
                )
            )

        replay_id = generate_id(REPLAY_ID_PREFIX)
        batch_trace_id = generate_id(TRACE_ID_PREFIX)
        initiated_at = self._clock()
        clean_reason = command.reason.strip()
        meta = {
            **command.audit_metadata,
            "target_stage": filt.target_stage.value,
            "idempotency_key": idem_key,
            "execution_engine": BULK_EXECUTION_ENGINE.value,
        }
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.actor,
            action=PlatformAuditAction.REPLAY_EXECUTE.value,
            resource_type=ReplayTargetType.BULK_FILTER.value.lower(),
            resource_id=replay_id,
            reason=clean_reason,
            metadata=meta,
        )
        if (audit_res := await self._ops_store.append_audit_log(audit_entry)).is_err:
            return Result.fail(audit_res.unwrap_err())

        create_res = await self._ledger.create_record(
            ReplayAuditRecord(
                id=replay_id,
                idempotency_key=idem_key,
                target_type=ReplayTargetType.BULK_FILTER,
                target_id=filt.source_system or "*",
                target_stage=filt.target_stage,
                trace_id=batch_trace_id,
                parent_trace_id=batch_trace_id,
                actor=command.actor,
                reason=clean_reason,
                payload_sha256=payload_sha,
                affected_records=len(rows),
                status=ReplayStatus.IN_FLIGHT,
                created_at=initiated_at,
            )
        )
        if create_res.is_err:
            create_err = create_res.unwrap_err()
            if isinstance(create_err, ConflictError):
                winner = await self._ledger.get_by_idempotency_key(idem_key)
                if winner is not None:
                    if winner.payload_sha256 != payload_sha:
                        return Result.fail(self._conflict_error(idem_key))
                    return Result.ok(build_idempotency_hit_outcome(winner))
            return Result.fail(create_err)

        dispatched = 0
        failed = 0
        delay_seconds = 1.0 / filt.rate_limit_per_sec
        try:
            for idx, ev in enumerate(rows):
                if idx > 0 and delay_seconds > 0:
                    await self._sleeper(delay_seconds)
                res = await self._replayer.replay_raw_event(
                    RawEventReplayRequest(
                        raw_event_id=ev.id,
                        source_system=ev.source_system,
                        event_type=ev.event_type,
                        new_trace_id=generate_id(TRACE_ID_PREFIX),
                        parent_trace_id=ev.trace_id or batch_trace_id,
                        actor=command.actor,
                        reason=clean_reason,
                        correlation_id=ev.correlation_id,
                        request_payload_json=ev.request_payload_json,
                        bronze_uri=ev.bronze_uri,
                        bronze_byte_offset=ev.bronze_byte_offset,
                        bronze_byte_length=ev.bronze_byte_length,
                        bronze_codec=ev.bronze_codec,
                        bronze_frame_sha256=ev.bronze_frame_sha256,
                        payload_hot_ref=ev.payload_hot_ref,
                        source_stream_ref=ev.source_stream_ref,
                        replay_id=replay_id,
                        tenant_id=command.tenant_id,
                        app_slug=command.app_slug,
                    )
                )
                dispatched, failed = (
                    (dispatched + 1, failed) if res.is_ok else (dispatched, failed + 1)
                )
        except BaseException:
            logger.error(
                "bulk_raw_event_replay_interrupted",
                replay_id=replay_id,
                dispatched_count=dispatched,
                total_selected=len(rows),
                actor_subject=command.actor,
            )
            await asyncio.shield(
                self._ledger.mark_status(
                    replay_id,
                    status=ReplayStatus.FAILED,
                    error_message=f"Bulk replay interrupted after {dispatched}/{len(rows)} events.",
                )
            )
            raise

        final_status = ReplayStatus.FAILED if (rows and dispatched == 0) else ReplayStatus.COMPLETED
        await self._ledger.mark_status(
            replay_id,
            status=final_status,
            error_message=f"{failed} raw event(s) failed Kafka replay." if failed > 0 else None,
        )
        logger.info(
            "bulk_raw_event_replay_completed",
            replay_id=replay_id,
            stage=filt.target_stage.value,
            matched_count=total,
            dispatched_count=dispatched,
            failed_count=failed,
            actor_subject=command.actor,
        )
        return Result.ok(
            AuditedBulkReplayOutcomeDto(
                result=BulkReplayExecutionResultDTO(
                    replay_id=replay_id,
                    parent_trace_id=batch_trace_id,
                    target_stage=filt.target_stage,
                    matched_count=total,
                    dispatched_count=dispatched,
                    failed_count=failed,
                    execution_engine=BULK_EXECUTION_ENGINE,
                    status=final_status,
                    initiated_at_utc=initiated_at,
                ),
                audit_log_id=audit_entry.id,
            )
        )


__all__ = [
    "MAX_SYNC_BULK_REPLAY_DURATION_SECONDS",
    "AuditedBulkReplayOutcomeDto",
    "ExecuteBulkReplayCommand",
    "ExecuteBulkReplayUseCase",
    "PreviewBulkReplayUseCase",
]
