"""DeviceCommandBatch domain model and co-located batch command enumerations."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from energy.domain.models.calendar_event import POLICY_KEY_RE
from energy.domain.models.ids import EnergyIdPrefix
from seedwork import (
    ConflictError,
    ConnectionProtocol,
    DomainError,
    Result,
    ValidationError,
    generate_id,
)
from seedwork.validation import normalize_optional_utc


class DeviceCommandType(StrEnum):
    """Remote smart-meter device control commands dispatched to Head-End Systems."""

    REMOTE_DISCONNECT = "REMOTE_DISCONNECT"
    REMOTE_RECONNECT = "REMOTE_RECONNECT"
    ON_DEMAND_READ = "ON_DEMAND_READ"
    PING = "PING"


class CommandResponseMode(StrEnum):
    """MDM callback delivery contract for bulk remote meter command execution."""

    AGGREGATED_FINAL = "AGGREGATED_FINAL"
    STREAMING = "STREAMING"


class DeviceCommandBatchStatus(StrEnum):
    """Lifecycle status of a multi-meter remote device command batch."""

    RECEIVED = "RECEIVED"
    WAITING_WINDOW = "WAITING_WINDOW"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    PARTIAL = "PARTIAL"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


COMMAND_TRANSPORTS: Final[frozenset[ConnectionProtocol]] = frozenset(
    {
        ConnectionProtocol.WEBHOOK,
        ConnectionProtocol.REST,
        ConnectionProtocol.KAFKA,
    }
)

TERMINAL_DEVICE_COMMAND_BATCH_STATUSES: Final[frozenset[DeviceCommandBatchStatus]] = frozenset(
    {
        DeviceCommandBatchStatus.COMPLETED,
        DeviceCommandBatchStatus.PARTIAL,
        DeviceCommandBatchStatus.EXPIRED,
        DeviceCommandBatchStatus.CANCELLED,
    }
)


@dataclass(frozen=True)
class DeviceCommandBatch:
    """Durable execution aggregate for a multi-meter MDM remote command batch."""

    id: str
    external_batch_id: str
    source_system: str
    source_transport: ConnectionProtocol
    command_type: DeviceCommandType
    response_mode: CommandResponseMode
    callback_transport: ConnectionProtocol
    callback_target: str | None
    status: DeviceCommandBatchStatus
    temporal_workflow_id: str | None
    raw_event_id: str | None
    expires_at_utc: datetime
    policy_key: str = "credit_disconnect_default"
    total_count: int = 0
    succeeded_count: int = 0
    failed_count: int = 0
    skipped_count: int = 0
    blocked_count: int = 0
    expired_count: int = 0
    cancelled_count: int = 0
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    trace_id: str | None = None
    completed_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        external_batch_id: str,
        source_system: str,
        source_transport: ConnectionProtocol,
        command_type: DeviceCommandType,
        response_mode: CommandResponseMode,
        callback_transport: ConnectionProtocol,
        expires_at_utc: datetime,
        total_count: int,
        policy_key: str = "credit_disconnect_default",
        callback_target: str | None = None,
        temporal_workflow_id: str | None = None,
        trace_id: str | None = None,
        raw_event_id: str | None = None,
        now_utc: datetime | None = None,
        batch_id: str | None = None,
    ) -> Result[DeviceCommandBatch, DomainError]:
        clean_ext = external_batch_id.strip()
        clean_src = source_system.strip().lower()
        clean_policy_key = policy_key.strip().lower()
        if not clean_ext or not clean_src:
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_BATCH",
                    message="external_batch_id and source_system must be non-empty.",
                    remediation_hint="Provide non-blank external_batch_id and source_system.",
                )
            )
        if (
            source_transport not in COMMAND_TRANSPORTS
            or callback_transport not in COMMAND_TRANSPORTS
        ):
            allowed = sorted(t.value for t in COMMAND_TRANSPORTS)
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_TRANSPORT",
                    message=(
                        f"Unsupported command transport (source={source_transport.value}, "
                        f"callback={callback_transport.value}); expected one of {allowed}."
                    ),
                    remediation_hint="Configure source_transport and callback_transport as WEBHOOK, REST, or KAFKA.",
                )
            )
        if not POLICY_KEY_RE.match(clean_policy_key):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_KEY",
                    message=f"policy_key '{policy_key}' must be 2-63 lowercase chars.",
                    remediation_hint="Provide a valid registered policy_key.",
                )
            )
        if expires_at_utc.tzinfo is None or expires_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="expires_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC expiry timestamp.",
                )
            )
        if isinstance(total_count, bool) or total_count < 1:
            return Result.fail(
                ValidationError(
                    code="EMPTY_COMMAND_BATCH",
                    message="DeviceCommandBatch requires at least one meter command.",
                    remediation_hint="Include one or more meter commands in the batch request.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        exp_utc = expires_at_utc.astimezone(UTC)
        if exp_utc <= ts:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_EXPIRY",
                    message="expires_at_utc must be strictly after created_at_utc.",
                    remediation_hint="Set expires_at_utc to a future UTC timestamp.",
                )
            )
        resolved_id = (batch_id.strip() if batch_id and batch_id.strip() else None) or generate_id(
            EnergyIdPrefix.DEVICE_COMMAND_BATCH
        )
        return Result.ok(
            cls(
                id=resolved_id,
                external_batch_id=clean_ext,
                source_system=clean_src,
                source_transport=source_transport,
                command_type=command_type,
                response_mode=response_mode,
                callback_transport=callback_transport,
                callback_target=(
                    callback_target.strip() if callback_target and callback_target.strip() else None
                ),
                status=DeviceCommandBatchStatus.RECEIVED,
                temporal_workflow_id=(
                    temporal_workflow_id.strip()
                    if temporal_workflow_id and temporal_workflow_id.strip()
                    else None
                ),
                raw_event_id=(
                    raw_event_id.strip() if raw_event_id and raw_event_id.strip() else None
                ),
                expires_at_utc=exp_utc,
                policy_key=clean_policy_key,
                total_count=total_count,
                created_at_utc=ts,
                trace_id=(trace_id.strip() if trace_id and trace_id.strip() else None),
            )
        )

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_DEVICE_COMMAND_BATCH_STATUSES

    def transition(
        self,
        *,
        status: DeviceCommandBatchStatus,
        succeeded_count: int | None = None,
        failed_count: int | None = None,
        skipped_count: int | None = None,
        blocked_count: int | None = None,
        expired_count: int | None = None,
        cancelled_count: int | None = None,
        completed_at_utc: datetime | None = None,
    ) -> Result[DeviceCommandBatch, DomainError]:
        """Advance batch lifecycle & outcome counters while enforcing terminal immutability."""
        if self.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_ALREADY_TERMINAL",
                    message=f"DeviceCommandBatch '{self.id}' is already terminal ({self.status.value}).",
                    remediation_hint="Do not mutate terminal command batches.",
                )
            )
        next_succ = self.succeeded_count if succeeded_count is None else succeeded_count
        next_fail = self.failed_count if failed_count is None else failed_count
        next_skip = self.skipped_count if skipped_count is None else skipped_count
        next_block = self.blocked_count if blocked_count is None else blocked_count
        next_exp = self.expired_count if expired_count is None else expired_count
        next_cancel = self.cancelled_count if cancelled_count is None else cancelled_count
        counts = (next_succ, next_fail, next_skip, next_block, next_exp, next_cancel)
        if any(isinstance(c, bool) or c < 0 for c in counts) or sum(counts) > self.total_count:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_COUNTS",
                    message="Batch outcome counts must be non-negative and sum to <= total_count.",
                    remediation_hint="Ensure outcome counts reconcile against total_count.",
                )
            )
        next_completed: datetime | None = self.completed_at_utc
        if status in TERMINAL_DEVICE_COMMAND_BATCH_STATUSES:
            if (
                completed_at_utc is None
                or completed_at_utc.tzinfo is None
                or completed_at_utc.utcoffset() is None
            ):
                return Result.fail(
                    ValidationError(
                        code="MISSING_COMPLETED_TIMESTAMP",
                        message="Terminal DeviceCommandBatch status requires an aware UTC completed_at_utc.",
                        remediation_hint="Provide an aware UTC completed_at_utc timestamp.",
                    )
                )
            next_completed = completed_at_utc.astimezone(UTC)
            if next_completed < self.created_at_utc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="completed_at_utc cannot precede created_at_utc.",
                        remediation_hint="Use monotonic UTC clock timestamps.",
                    )
                )
        return Result.ok(
            replace(
                self,
                status=status,
                succeeded_count=next_succ,
                failed_count=next_fail,
                skipped_count=next_skip,
                blocked_count=next_block,
                expired_count=next_exp,
                cancelled_count=next_cancel,
                completed_at_utc=next_completed,
            )
        )
