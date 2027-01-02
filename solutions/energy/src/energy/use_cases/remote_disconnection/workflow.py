"""Deterministic Temporal workflows, DTOs & constants for Credit-Driven Remote Disconnection.

Step 1 (``RemoteDisconnectWorkflow`` — Send to HES):
  Materializes batch/commands, evaluates regulatory window (interruptible by operator cancel
  or pre-dispatch CIS payment-cleared signals), screens safety/billing/outage eligibility,
  dispatches rate-paced HES chunks, registers Root-1 ``WorkflowLink``s for async commands,
  and completes immediately without sleeping for HES responses.

Step 2 (``RemoteDisconnectResponseWorkflow`` — Receive from HES):
  Invoked via Root-1 Platform Ingress (Webhook, Kafka, or API), correlates back to Step 1
  via ``WorkflowLink``, transitions commands to terminal, delivers streaming/final MDM
  results, and atomically finalizes the batch when the last command completes.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Final, NoReturn

from temporalio import workflow
from temporalio.common import RetryPolicy

from energy.domain.rules import WindowDecisionKind
from temporal.contracts import (
    DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS,
    WorkflowTaskQueue,
    egress_task_queue,
)
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

WORKFLOW_REMOTE_DISCONNECT: Final[str] = "energy.RemoteDisconnectWorkflow"
WORKFLOW_REMOTE_DISCONNECT_RESPONSE: Final[str] = "energy.RemoteDisconnectResponseWorkflow"

REMOTE_DISCONNECT_INBOUND_HANDLER_KEY: Final[str] = "energy.remote_disconnect.response"
REMOTE_DISCONNECT_INBOUND_EVENT_TYPE: Final[str] = "energy.remote_disconnect.response"

SIGNAL_PAYMENT_CLEARED: Final[str] = "payment_cleared"
SIGNAL_CANCEL_BATCH: Final[str] = "cancel_batch"

ACTIVITY_INIT_DISCONNECT_BATCH: Final[str] = "energy.remote_disconnect.init_batch"
ACTIVITY_EVALUATE_DISCONNECT_WINDOW: Final[str] = "energy.remote_disconnect.evaluate_window"
ACTIVITY_PLAN_DISCONNECT_DISPATCH: Final[str] = "energy.remote_disconnect.plan_dispatch"
ACTIVITY_DISPATCH_HES_CHUNK: Final[str] = "energy.remote_disconnect.dispatch_hes_chunk"
ACTIVITY_PROCESS_PAYMENT_SIGNALS: Final[str] = "energy.remote_disconnect.process_payment_signals"
ACTIVITY_FINALIZE_DISCONNECT_BATCH: Final[str] = "energy.remote_disconnect.finalize_batch"
ACTIVITY_PROCESS_DISCONNECT_RESPONSE: Final[str] = "energy.remote_disconnect.process_response"

DEFAULT_DISCONNECT_POLICY_KEY: Final[str] = "credit_disconnect_default"
DEFAULT_HES_DISPATCH_CHUNK_SIZE: Final[int] = 50
MAX_SIGNALS_PER_ACTIVITY: Final[int] = 100
_MAX_CONCURRENT_HES_GROUPS: Final[int] = 12
_MAX_WINDOW_DEFERRAL_ITERATIONS: Final[int] = 100
_MAX_SIGNAL_DRAIN_BATCHES_PER_PASS: Final[int] = 10


class DisconnectBatchPhase(StrEnum):
    """Lifecycle phases exposed by ``RemoteDisconnectWorkflow.get_progress``."""

    INITIALIZING = "INITIALIZING"
    WAITING_WINDOW = "WAITING_WINDOW"
    PLANNING = "PLANNING"
    DISPATCHING = "DISPATCHING"
    FINALIZING = "FINALIZING"
    COMPLETED = "COMPLETED"


class FinalizationReason(StrEnum):
    """Explicit reason triggering ``finalize_disconnect_batch``."""

    DISPATCH_COMPLETED = "DISPATCH_COMPLETED"
    TTL_EXPIRED = "TTL_EXPIRED"
    EXPIRED_BEFORE_WINDOW = "EXPIRED_BEFORE_WINDOW"
    CANCELLED = "CANCELLED"


class DisconnectWorkflowOutcomeStatus(StrEnum):
    """Non-terminal Step 1 outcome status when async HES responses are still in flight."""

    AWAITING_HES_RESPONSES = "AWAITING_HES_RESPONSES"


class RemoteDisconnectInboundOutcome(StrEnum):
    """Canonical outcome codes returned by inbound HES disconnect response processing."""

    SUCCESS = "SUCCESS"
    NOT_FOUND = "NOT_FOUND"
    INVALID_PAYLOAD = "INVALID_PAYLOAD"
    DUPLICATE_IGNORED = "DUPLICATE_IGNORED"
    LATE_SUPPRESSED = "LATE_SUPPRESSED"
    COMMAND_NOT_FOUND = "COMMAND_NOT_FOUND"
    BATCH_NOT_FOUND = "BATCH_NOT_FOUND"


@dataclass(frozen=True)
class PaymentClearedSignal:
    """Claim-Check signal delivered when CIS reports payment cleared during window deferral."""

    raw_event_id: str = ""
    correlation_id: str = ""
    correlation_key: str = ""
    endpoint_slug: str = ""
    event_name: str = "billing.payment_cleared"
    bronze_uri: str | None = None
    account_number: str | None = None
    meter_serial: str | None = None
    payment_reference: str | None = None


@dataclass(frozen=True)
class CancelDisconnectBatchSignal:
    """Operator cancellation signal terminating remaining non-terminal commands in a batch."""

    reason: str = "Cancelled by operator"
    requested_by: str = "OPERATOR"


@dataclass(frozen=True)
class RemoteDisconnectInput:
    """Transport-agnostic Claim-Check workflow input for Step 1 (Send to HES or Post-Dispatch Cancel)."""

    raw_event_id: str = ""
    correlation_id: str | None = None
    trace_id: str | None = None
    endpoint_slug: str = ""
    event_name: str = "meter.remote_disconnect"
    bronze_uri: str | None = None
    connection_id: str | None = None
    source_transport: str = "WEBHOOK"
    policy_key: str = DEFAULT_DISCONNECT_POLICY_KEY
    batch_id: str | None = None
    cancel_batch_id: str | None = None
    total_count: int = 0
    expires_at_utc: str | None = None
    window_closes_at_utc: str | None = None
    cancel_requested: bool = False
    cancel_reason: str | None = None
    payment_signals_backlog: tuple[PaymentClearedSignal, ...] = ()

    @property
    def effective_correlation_id(self) -> str:
        """Return external correlation_id, falling back to trace_id, batch_id, or raw_event_id."""
        if self.correlation_id and self.correlation_id.strip():
            return self.correlation_id.strip()
        if self.trace_id and self.trace_id.strip():
            return self.trace_id.strip()
        if self.cancel_batch_id and self.cancel_batch_id.strip():
            return self.cancel_batch_id.strip()
        return self.raw_event_id


@dataclass(frozen=True)
class RemoteDisconnectResponseWorkflowInput:
    """Claim-Check input dispatched by Root-1 Ingress for inbound HES disconnect responses."""

    raw_event_id: str
    trace_id: str
    correlation_id: str | None = None
    endpoint_slug: str = ""
    event_name: str = ""
    bronze_uri: str | None = None
    connection_id: str | None = None


@dataclass(frozen=True)
class ProcessDisconnectResponseInput:
    """Activity input passing workflow execution identity + Claim-Check payload."""

    child_workflow_id: str
    child_workflow_type: str
    request: RemoteDisconnectResponseWorkflowInput


@dataclass(frozen=True)
class ProcessDisconnectResponseOutcomeDto:
    """Structured outcome returned by Step 2 inbound disconnect response workflows."""

    outcome: str
    parent_workflow_id: str | None = None
    command_id: str | None = None
    batch_id: str | None = None


@dataclass(frozen=True)
class RemoteDisconnectProgressDto:
    """Live query projection exposed via ``get_progress`` on ``RemoteDisconnectWorkflow``."""

    batch_id: str | None
    phase: str
    total_count: int = 0
    buffered_payment_signals: int = 0
    cancel_requested: bool = False
    next_window_open_utc: str | None = None
    expires_at_utc: str | None = None


@dataclass(frozen=True)
class RemoteDisconnectOutcomeDto:
    """Outcome returned when Step 1 ``RemoteDisconnectWorkflow`` completes."""

    batch_id: str
    external_batch_id: str
    status: str
    total_count: int
    succeeded_count: int
    failed_count: int
    skipped_count: int
    blocked_count: int
    expired_count: int
    cancelled_count: int = 0
    awaiting_hes_count: int = 0
    result_delivered: bool = False
    result_delivery_ledger_id: str | None = None


@dataclass(frozen=True)
class InitializeBatchRequestDto:
    """Request to materialize a durable DeviceCommandBatch and per-meter DeviceCommands."""

    raw_event_id: str
    correlation_id: str
    workflow_id: str
    trace_id: str | None = None
    endpoint_slug: str = ""
    bronze_uri: str | None = None
    source_transport: str = "WEBHOOK"
    policy_key: str = DEFAULT_DISCONNECT_POLICY_KEY
    now_utc: str | None = None


@dataclass(frozen=True)
class InitializeBatchResultDto:
    """Lightweight Claim-Check reference returned after persisting the batch & commands."""

    batch_id: str
    external_batch_id: str
    total_count: int
    expires_at_utc: str
    policy_key: str = DEFAULT_DISCONNECT_POLICY_KEY
    already_terminal: bool = False


@dataclass(frozen=True)
class EvaluateBatchWindowRequestDto:
    """Request to evaluate DB disconnect policy + utility calendar at ``now_utc``."""

    batch_id: str
    policy_key: str
    now_utc: str


@dataclass(frozen=True)
class EvaluateBatchWindowResultDto:
    """Window evaluation result governing immediate dispatch, deferral, or pre-window expiry."""

    decision: str
    reason_code: str
    detail: str
    next_open_utc: str | None = None
    window_closes_at_utc: str | None = None
    expires_at_utc: str | None = None


@dataclass(frozen=True)
class HesDispatchGroupDto:
    """Claim-Check metadata for one vendor HES group of eligible commands (zero inline IDs)."""

    hes_vendor: str
    hes_connection_id: str | None
    pending_count: int
    max_commands_per_min: int


@dataclass(frozen=True)
class PlanDispatchRequestDto:
    """Request to evaluate per-meter safety/billing/outage/relay eligibility and group by HES."""

    batch_id: str
    policy_key: str
    correlation_id: str
    now_utc: str


@dataclass(frozen=True)
class PlanDispatchResultDto:
    """Result of eligibility screening with Claim-Check HES vendor group counts."""

    groups: tuple[HesDispatchGroupDto, ...]
    eligible_count: int
    pre_terminal_count: int
    chunk_size: int = DEFAULT_HES_DISPATCH_CHUNK_SIZE


@dataclass(frozen=True)
class DispatchHesChunkRequestDto:
    """Claim-Check request to dispatch one bounded chunk of eligible commands to a single HES."""

    batch_id: str
    hes_vendor: str
    hes_connection_id: str | None
    correlation_id: str
    now_utc: str
    limit: int = DEFAULT_HES_DISPATCH_CHUNK_SIZE
    command_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class DispatchHesChunkResultDto:
    """Counts of synchronous terminal completions vs asynchronous in-flight commands."""

    sync_terminal_count: int
    async_dispatched_count: int
    failed_count: int
    processed_count: int = 0
    has_more: bool = False


@dataclass(frozen=True)
class ProcessPaymentSignalsRequestDto:
    """Micro-batched Claim-Check pre-dispatch payment-cleared signal processing request."""

    batch_id: str
    correlation_id: str
    payment_signals: tuple[PaymentClearedSignal, ...] = ()
    now_utc: str | None = None


@dataclass(frozen=True)
class ProcessPaymentSignalsResultDto:
    """Summary of pre-dispatch payment signal transitions."""

    processed_payment_signals: int


@dataclass(frozen=True)
class FinalizeDisconnectBatchRequestDto:
    """Request to close batch if complete (or cancel/expire) and deliver final MDM result."""

    batch_id: str
    policy_key: str
    correlation_id: str
    now_utc: str
    finalization_reason: FinalizationReason = FinalizationReason.DISPATCH_COMPLETED
    cancel_reason: str | None = None


@dataclass(frozen=True)
class FinalizeDisconnectBatchResultDto:
    """Final or post-dispatch batch counters and outbound MDM result receipt metadata."""

    batch_id: str
    external_batch_id: str
    status: str
    total_count: int
    succeeded_count: int
    failed_count: int
    skipped_count: int
    blocked_count: int
    expired_count: int
    cancelled_count: int
    awaiting_hes_count: int = 0
    result_delivered: bool = False
    result_delivery_ledger_id: str | None = None


def _standard_retry_policy() -> RetryPolicy:
    return build_activity_retry_policy(
        initial_interval_seconds=1.0,
        maximum_interval_seconds=30.0,
        maximum_attempts=5,
    )


def _should_continue_as_new() -> bool:
    info = workflow.info()
    return (
        info.is_continue_as_new_suggested()
        or info.get_current_history_length() >= DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS
    )


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if raw is None or not raw.strip():
        return None
    normalized = raw.strip()
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _format_iso_utc(value: datetime | None) -> str | None:
    return value.astimezone(UTC).isoformat() if value is not None else None


@dataclass
class _DisconnectState:
    batch_id: str | None = None
    policy_key: str = ""
    phase: DisconnectBatchPhase = DisconnectBatchPhase.INITIALIZING
    total_count: int = 0
    payment_signals: list[PaymentClearedSignal] = field(default_factory=list)
    cancel_requested: bool = False
    cancel_reason: str | None = None
    next_window_open_utc: datetime | None = None
    window_closes_at_utc: datetime | None = None
    expires_at_utc: datetime | None = None
    signal_drain_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def to_progress_dto(self) -> RemoteDisconnectProgressDto:
        return RemoteDisconnectProgressDto(
            batch_id=self.batch_id,
            phase=self.phase.value,
            total_count=self.total_count,
            buffered_payment_signals=len(self.payment_signals),
            cancel_requested=self.cancel_requested,
            next_window_open_utc=_format_iso_utc(self.next_window_open_utc),
            expires_at_utc=_format_iso_utc(self.expires_at_utc),
        )

    def is_expired(self) -> bool:
        return self.expires_at_utc is not None and workflow.now() >= self.expires_at_utc

    def is_window_closed(self) -> bool:
        return self.window_closes_at_utc is not None and workflow.now() >= self.window_closes_at_utc


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(
        ACTIVITY_INIT_DISCONNECT_BATCH,
        ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
        ACTIVITY_PLAN_DISCONNECT_DISPATCH,
        ACTIVITY_DISPATCH_HES_CHUNK,
        ACTIVITY_PROCESS_PAYMENT_SIGNALS,
        ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ),
)
@workflow.defn(name=WORKFLOW_REMOTE_DISCONNECT)
class RemoteDisconnectWorkflow:
    """Step 1 (Send to HES): Policy/window-gated disconnect dispatch registering WorkflowLinks."""

    def __init__(self) -> None:
        self._state = _DisconnectState()

    @workflow.signal(name=SIGNAL_PAYMENT_CLEARED)
    def on_payment_cleared(self, signal: PaymentClearedSignal) -> None:
        """Buffer a real-time CIS payment-cleared signal to skip pending meter disconnects."""
        self._state.payment_signals.append(signal)

    @workflow.signal(name=SIGNAL_CANCEL_BATCH)
    def on_cancel_batch(self, signal: CancelDisconnectBatchSignal) -> None:
        """Request immediate cancellation of all non-terminal commands in this batch."""
        self._state.cancel_requested = True
        self._state.cancel_reason = signal.reason.strip() or "Cancelled by operator"

    @workflow.query(name="get_progress")
    def get_progress(self) -> RemoteDisconnectProgressDto:
        """Return live orchestration state for operator and cockpit observability."""
        return self._state.to_progress_dto()

    async def _drain_payment_signals(
        self,
        *,
        batch_id: str,
        correlation_id: str,
        max_batches: int = _MAX_SIGNAL_DRAIN_BATCHES_PER_PASS,
    ) -> None:
        state = self._state
        async with state.signal_drain_lock:
            retry_policy = _standard_retry_policy()
            batches_run = 0
            while state.payment_signals and batches_run < max_batches:
                pay_slice = tuple(state.payment_signals[:MAX_SIGNALS_PER_ACTIVITY])
                del state.payment_signals[: len(pay_slice)]
                await workflow.execute_activity(
                    ACTIVITY_PROCESS_PAYMENT_SIGNALS,
                    ProcessPaymentSignalsRequestDto(
                        batch_id=batch_id,
                        correlation_id=correlation_id,
                        payment_signals=pay_slice,
                        now_utc=workflow.now().isoformat(),
                    ),
                    task_queue=WorkflowTaskQueue.DEFAULT.value,
                    start_to_close_timeout=timedelta(seconds=60),
                    heartbeat_timeout=timedelta(seconds=20),
                    retry_policy=retry_policy,
                    result_type=ProcessPaymentSignalsResultDto,
                )
                batches_run += 1

    async def _continue_as_new(self, cmd: RemoteDisconnectInput, *, batch_id: str) -> NoReturn:
        state = self._state
        while len(state.payment_signals) > MAX_SIGNALS_PER_ACTIVITY:
            await self._drain_payment_signals(
                batch_id=batch_id,
                correlation_id=cmd.effective_correlation_id,
                max_batches=10,
            )
        workflow.continue_as_new(
            RemoteDisconnectInput(
                raw_event_id=cmd.raw_event_id,
                correlation_id=cmd.correlation_id,
                trace_id=cmd.trace_id,
                endpoint_slug=cmd.endpoint_slug,
                event_name=cmd.event_name,
                bronze_uri=cmd.bronze_uri,
                connection_id=cmd.connection_id,
                source_transport=cmd.source_transport,
                policy_key=state.policy_key or cmd.policy_key,
                batch_id=batch_id,
                total_count=state.total_count,
                expires_at_utc=_format_iso_utc(state.expires_at_utc),
                window_closes_at_utc=_format_iso_utc(state.window_closes_at_utc),
                cancel_requested=state.cancel_requested,
                cancel_reason=state.cancel_reason,
                payment_signals_backlog=tuple(state.payment_signals),
            )
        )

    async def _finalize(
        self,
        *,
        batch_id: str,
        policy_key: str,
        correlation_id: str,
        reason: FinalizationReason,
        cancel_reason: str | None = None,
    ) -> RemoteDisconnectOutcomeDto:
        state = self._state
        state.phase = DisconnectBatchPhase.FINALIZING
        while state.payment_signals:
            await self._drain_payment_signals(
                batch_id=batch_id, correlation_id=correlation_id, max_batches=50
            )
        effective_reason = (
            FinalizationReason.CANCELLED
            if reason is FinalizationReason.CANCELLED or state.cancel_requested
            else reason
        )
        final_res: FinalizeDisconnectBatchResultDto = await workflow.execute_activity(
            ACTIVITY_FINALIZE_DISCONNECT_BATCH,
            FinalizeDisconnectBatchRequestDto(
                batch_id=batch_id,
                policy_key=policy_key,
                correlation_id=correlation_id,
                now_utc=workflow.now().isoformat(),
                finalization_reason=effective_reason,
                cancel_reason=cancel_reason or state.cancel_reason,
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=_standard_retry_policy(),
            result_type=FinalizeDisconnectBatchResultDto,
        )
        state.phase = DisconnectBatchPhase.COMPLETED
        return RemoteDisconnectOutcomeDto(
            batch_id=final_res.batch_id,
            external_batch_id=final_res.external_batch_id,
            status=final_res.status,
            total_count=final_res.total_count,
            succeeded_count=final_res.succeeded_count,
            failed_count=final_res.failed_count,
            skipped_count=final_res.skipped_count,
            blocked_count=final_res.blocked_count,
            expired_count=final_res.expired_count,
            cancelled_count=final_res.cancelled_count,
            awaiting_hes_count=final_res.awaiting_hes_count,
            result_delivered=final_res.result_delivered,
            result_delivery_ledger_id=final_res.result_delivery_ledger_id,
        )

    async def _await_window_gate(
        self, cmd: RemoteDisconnectInput, *, batch_id: str
    ) -> FinalizationReason | None:
        state = self._state
        standard_retry = _standard_retry_policy()
        state.phase = DisconnectBatchPhase.WAITING_WINDOW
        for _ in range(_MAX_WINDOW_DEFERRAL_ITERATIONS):
            if state.cancel_requested:
                return FinalizationReason.CANCELLED
            if state.payment_signals:
                await self._drain_payment_signals(
                    batch_id=batch_id, correlation_id=cmd.effective_correlation_id
                )
            win_res: EvaluateBatchWindowResultDto = await workflow.execute_activity(
                ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
                EvaluateBatchWindowRequestDto(
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    now_utc=workflow.now().isoformat(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(seconds=20),
                retry_policy=standard_retry,
                result_type=EvaluateBatchWindowResultDto,
            )
            if win_res.expires_at_utc is not None:
                state.expires_at_utc = _parse_iso_utc(win_res.expires_at_utc)
            if win_res.decision == WindowDecisionKind.ALLOWED_NOW.value:
                state.next_window_open_utc = None
                state.window_closes_at_utc = _parse_iso_utc(win_res.window_closes_at_utc)
                return None
            target_open = _parse_iso_utc(win_res.next_open_utc)
            if (
                win_res.decision == WindowDecisionKind.EXPIRED_BEFORE_WINDOW.value
                or target_open is None
            ):
                return FinalizationReason.EXPIRED_BEFORE_WINDOW

            state.next_window_open_utc = target_open
            while True:
                if state.cancel_requested:
                    return FinalizationReason.CANCELLED
                if state.payment_signals:
                    await self._drain_payment_signals(
                        batch_id=batch_id, correlation_id=cmd.effective_correlation_id
                    )
                    if _should_continue_as_new():
                        await self._continue_as_new(cmd, batch_id=batch_id)
                remaining_s = (target_open - workflow.now()).total_seconds()
                if remaining_s <= 0.0:
                    break
                try:
                    await workflow.wait_condition(
                        lambda: state.cancel_requested or bool(state.payment_signals),
                        timeout=timedelta(seconds=remaining_s),
                    )
                except TimeoutError:
                    break
        return FinalizationReason.EXPIRED_BEFORE_WINDOW

    async def _wait_chunk_pace(
        self,
        *,
        batch_id: str,
        correlation_id: str,
        processed_count: int,
        max_commands_per_min: int,
    ) -> bool:
        state = self._state
        pace_seconds = (processed_count / float(max_commands_per_min)) * 60.0
        now = workflow.now()
        if state.window_closes_at_utc is not None:
            rem_win = (state.window_closes_at_utc - now).total_seconds()
            if rem_win <= 0.0:
                return True
            pace_seconds = min(pace_seconds, rem_win)
        if state.expires_at_utc is not None:
            rem_exp = (state.expires_at_utc - now).total_seconds()
            if rem_exp <= 0.0:
                return False
            pace_seconds = min(pace_seconds, rem_exp)
        if pace_seconds <= 0.0:
            return False

        pace_deadline = now + timedelta(seconds=pace_seconds)
        while True:
            if state.cancel_requested or state.is_expired():
                return False
            if state.is_window_closed():
                return True
            if state.payment_signals:
                await self._drain_payment_signals(batch_id=batch_id, correlation_id=correlation_id)
                continue
            remaining_pace = (pace_deadline - workflow.now()).total_seconds()
            if remaining_pace <= 0.0:
                return False
            try:
                await workflow.wait_condition(
                    lambda: state.cancel_requested or bool(state.payment_signals),
                    timeout=timedelta(seconds=remaining_pace),
                )
            except TimeoutError:
                return False

    async def _dispatch_hes_group(
        self,
        *,
        batch_id: str,
        correlation_id: str,
        group: HesDispatchGroupDto,
        chunk_size: int,
    ) -> tuple[bool, bool]:
        state = self._state
        task_queue = egress_task_queue(group.hes_vendor)
        retry_policy = build_activity_retry_policy(
            initial_interval_seconds=1.0,
            maximum_interval_seconds=30.0,
            maximum_attempts=4,
        )
        paused_for_window = False
        needs_can = False
        safe_chunk_size = max(1, chunk_size)
        max_chunks = (max(1, group.pending_count) // safe_chunk_size) + 2

        for _ in range(max_chunks):
            if state.cancel_requested or state.is_expired():
                break
            if state.is_window_closed():
                paused_for_window = True
                break
            if state.payment_signals:
                await self._drain_payment_signals(batch_id=batch_id, correlation_id=correlation_id)
                if state.cancel_requested or state.is_expired():
                    break
                if state.is_window_closed():
                    paused_for_window = True
                    break
            if _should_continue_as_new():
                needs_can = True
                break

            chunk_res: DispatchHesChunkResultDto = await workflow.execute_activity(
                ACTIVITY_DISPATCH_HES_CHUNK,
                DispatchHesChunkRequestDto(
                    batch_id=batch_id,
                    hes_vendor=group.hes_vendor,
                    hes_connection_id=group.hes_connection_id,
                    limit=safe_chunk_size,
                    correlation_id=correlation_id,
                    now_utc=workflow.now().isoformat(),
                ),
                task_queue=task_queue,
                start_to_close_timeout=timedelta(seconds=120),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=retry_policy,
                result_type=DispatchHesChunkResultDto,
            )
            if not chunk_res.has_more or chunk_res.processed_count == 0:
                break
            if (
                not state.cancel_requested
                and not state.is_expired()
                and group.max_commands_per_min > 0
            ):
                paused_for_window = await self._wait_chunk_pace(
                    batch_id=batch_id,
                    correlation_id=correlation_id,
                    processed_count=chunk_res.processed_count,
                    max_commands_per_min=group.max_commands_per_min,
                )
                if paused_for_window:
                    break
        return paused_for_window, needs_can

    async def _run_dispatch_cycles(
        self, cmd: RemoteDisconnectInput, *, batch_id: str
    ) -> RemoteDisconnectOutcomeDto | None:
        state = self._state
        standard_retry = _standard_retry_policy()
        for _ in range(_MAX_WINDOW_DEFERRAL_ITERATIONS):
            abort_reason = await self._await_window_gate(cmd, batch_id=batch_id)
            if abort_reason is not None:
                return await self._finalize(
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    correlation_id=cmd.effective_correlation_id,
                    reason=abort_reason,
                )

            state.phase = DisconnectBatchPhase.PLANNING
            if state.payment_signals:
                await self._drain_payment_signals(
                    batch_id=batch_id, correlation_id=cmd.effective_correlation_id
                )
            plan_res: PlanDispatchResultDto = await workflow.execute_activity(
                ACTIVITY_PLAN_DISCONNECT_DISPATCH,
                PlanDispatchRequestDto(
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    correlation_id=cmd.effective_correlation_id,
                    now_utc=workflow.now().isoformat(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=120),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=standard_retry,
                result_type=PlanDispatchResultDto,
            )

            state.phase = DisconnectBatchPhase.DISPATCHING
            if not plan_res.groups or state.cancel_requested or state.is_expired():
                break

            sem = asyncio.Semaphore(_MAX_CONCURRENT_HES_GROUPS)

            async def _dispatch_bounded(
                group: HesDispatchGroupDto,
                *,
                gate: asyncio.Semaphore,
                chunk_size: int,
            ) -> tuple[bool, bool]:
                async with gate:
                    return await self._dispatch_hes_group(
                        batch_id=batch_id,
                        correlation_id=cmd.effective_correlation_id,
                        group=group,
                        chunk_size=chunk_size,
                    )

            raw_results = await asyncio.gather(
                *(
                    _dispatch_bounded(group, gate=sem, chunk_size=plan_res.chunk_size)
                    for group in plan_res.groups
                ),
                return_exceptions=True,
            )
            any_paused = False
            any_can = False
            for group, outcome in zip(plan_res.groups, raw_results, strict=True):
                if isinstance(outcome, BaseException):
                    if not isinstance(outcome, Exception):
                        raise outcome
                    workflow.logger.error(
                        "disconnect_hes_group_dispatch_failed",
                        extra={
                            "batch_id": batch_id,
                            "hes_vendor": group.hes_vendor,
                            "error": str(outcome),
                        },
                    )
                    continue
                paused_win, group_can = outcome
                any_paused = any_paused or paused_win
                any_can = any_can or group_can

            if any_can and not state.cancel_requested and not state.is_expired():
                await self._continue_as_new(cmd, batch_id=batch_id)
            if any_paused and not state.cancel_requested and not state.is_expired():
                continue
            break
        return None

    @workflow.run
    async def run(self, cmd: RemoteDisconnectInput) -> RemoteDisconnectOutcomeDto:
        state = self._state
        state.policy_key = cmd.policy_key
        if cmd.cancel_batch_id and cmd.cancel_batch_id.strip():
            state.batch_id = cmd.cancel_batch_id.strip()
            state.cancel_requested = True
            state.cancel_reason = cmd.cancel_reason or "Cancelled by operator"
            return await self._finalize(
                batch_id=state.batch_id,
                policy_key=state.policy_key,
                correlation_id=cmd.effective_correlation_id,
                reason=FinalizationReason.CANCELLED,
                cancel_reason=state.cancel_reason,
            )

        if cmd.payment_signals_backlog:
            state.payment_signals.extend(cmd.payment_signals_backlog)
        if cmd.cancel_requested:
            state.cancel_requested = True
            state.cancel_reason = cmd.cancel_reason

        if cmd.batch_id is None:
            state.phase = DisconnectBatchPhase.INITIALIZING
            init_res: InitializeBatchResultDto = await workflow.execute_activity(
                ACTIVITY_INIT_DISCONNECT_BATCH,
                InitializeBatchRequestDto(
                    raw_event_id=cmd.raw_event_id,
                    correlation_id=cmd.effective_correlation_id,
                    workflow_id=workflow.info().workflow_id,
                    trace_id=cmd.trace_id,
                    endpoint_slug=cmd.endpoint_slug,
                    bronze_uri=cmd.bronze_uri,
                    source_transport=cmd.source_transport,
                    policy_key=cmd.policy_key,
                    now_utc=workflow.now().isoformat(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=60),
                heartbeat_timeout=timedelta(seconds=20),
                retry_policy=_standard_retry_policy(),
                result_type=InitializeBatchResultDto,
            )
            batch_id = init_res.batch_id
            state.batch_id = batch_id
            state.policy_key = init_res.policy_key
            state.total_count = init_res.total_count
            state.expires_at_utc = _parse_iso_utc(init_res.expires_at_utc)
            if init_res.already_terminal:
                return await self._finalize(
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    correlation_id=cmd.effective_correlation_id,
                    reason=FinalizationReason.DISPATCH_COMPLETED,
                )
        else:
            batch_id = cmd.batch_id
            state.batch_id = batch_id
            state.total_count = cmd.total_count
            state.expires_at_utc = _parse_iso_utc(cmd.expires_at_utc)
            state.window_closes_at_utc = _parse_iso_utc(cmd.window_closes_at_utc)

        early_outcome = await self._run_dispatch_cycles(cmd, batch_id=batch_id)
        if early_outcome is not None:
            return early_outcome

        if state.cancel_requested:
            final_reason = FinalizationReason.CANCELLED
        elif state.is_expired():
            final_reason = FinalizationReason.TTL_EXPIRED
        else:
            final_reason = FinalizationReason.DISPATCH_COMPLETED

        return await self._finalize(
            batch_id=batch_id,
            policy_key=state.policy_key,
            correlation_id=cmd.effective_correlation_id,
            reason=final_reason,
        )


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_PROCESS_DISCONNECT_RESPONSE,),
)
@workflow.defn(name=WORKFLOW_REMOTE_DISCONNECT_RESPONSE)
class RemoteDisconnectResponseWorkflow:
    """Step 2 (Receive from HES): Correlates async HES response via WorkflowLink & notifies MDM."""

    @workflow.run
    async def run(
        self, payload: RemoteDisconnectResponseWorkflowInput
    ) -> ProcessDisconnectResponseOutcomeDto:
        info = workflow.info()
        result: ProcessDisconnectResponseOutcomeDto = await workflow.execute_activity(
            ACTIVITY_PROCESS_DISCONNECT_RESPONSE,
            ProcessDisconnectResponseInput(
                child_workflow_id=info.workflow_id,
                child_workflow_type=info.workflow_type,
                request=payload,
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=_standard_retry_policy(),
            result_type=ProcessDisconnectResponseOutcomeDto,
        )
        return result


__all__ = [
    "ACTIVITY_DISPATCH_HES_CHUNK",
    "ACTIVITY_EVALUATE_DISCONNECT_WINDOW",
    "ACTIVITY_FINALIZE_DISCONNECT_BATCH",
    "ACTIVITY_INIT_DISCONNECT_BATCH",
    "ACTIVITY_PLAN_DISCONNECT_DISPATCH",
    "ACTIVITY_PROCESS_DISCONNECT_RESPONSE",
    "ACTIVITY_PROCESS_PAYMENT_SIGNALS",
    "DEFAULT_DISCONNECT_POLICY_KEY",
    "DEFAULT_HES_DISPATCH_CHUNK_SIZE",
    "MAX_SIGNALS_PER_ACTIVITY",
    "REMOTE_DISCONNECT_INBOUND_EVENT_TYPE",
    "REMOTE_DISCONNECT_INBOUND_HANDLER_KEY",
    "SIGNAL_CANCEL_BATCH",
    "SIGNAL_PAYMENT_CLEARED",
    "WORKFLOW_REMOTE_DISCONNECT",
    "WORKFLOW_REMOTE_DISCONNECT_RESPONSE",
    "CancelDisconnectBatchSignal",
    "DisconnectBatchPhase",
    "DisconnectWorkflowOutcomeStatus",
    "DispatchHesChunkRequestDto",
    "DispatchHesChunkResultDto",
    "EvaluateBatchWindowRequestDto",
    "EvaluateBatchWindowResultDto",
    "FinalizationReason",
    "FinalizeDisconnectBatchRequestDto",
    "FinalizeDisconnectBatchResultDto",
    "HesDispatchGroupDto",
    "InitializeBatchRequestDto",
    "InitializeBatchResultDto",
    "PaymentClearedSignal",
    "PlanDispatchRequestDto",
    "PlanDispatchResultDto",
    "ProcessDisconnectResponseInput",
    "ProcessDisconnectResponseOutcomeDto",
    "ProcessPaymentSignalsRequestDto",
    "ProcessPaymentSignalsResultDto",
    "RemoteDisconnectInboundOutcome",
    "RemoteDisconnectInput",
    "RemoteDisconnectOutcomeDto",
    "RemoteDisconnectProgressDto",
    "RemoteDisconnectResponseWorkflow",
    "RemoteDisconnectResponseWorkflowInput",
    "RemoteDisconnectWorkflow",
]
