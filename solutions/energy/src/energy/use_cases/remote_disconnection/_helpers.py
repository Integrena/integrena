"""Deterministic Temporal state, signal-drain, Continue-As-New, and finalization helpers."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import NoReturn

from temporalio import workflow
from temporalio.common import RetryPolicy

from energy.use_cases.remote_disconnection.contracts import (
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
    MAX_SIGNALS_PER_ACTIVITY,
    DisconnectBatchPhase,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    HesCommandResultSignal,
    PaymentClearedSignal,
    ProcessSignalsBatchRequestDto,
    ProcessSignalsBatchResultDto,
    RemoteDisconnectBatchInput,
    RemoteDisconnectBatchOutcomeDto,
    RemoteDisconnectBatchProgressDto,
)
from temporal.contracts import DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS, WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy

MAX_WINDOW_DEFERRAL_ITERATIONS = 100
MAX_SIGNAL_DRAIN_BATCHES_PER_PASS = 10


@dataclass
class DisconnectBatchState:
    """Mutable deterministic orchestration state for one RemoteDisconnectBatchWorkflow run."""

    batch_id: str | None = None
    policy_key: str = ""
    phase: DisconnectBatchPhase = DisconnectBatchPhase.INITIALIZING
    total_count: int = 0
    pending_async_count: int = 0
    hes_signals: list[HesCommandResultSignal] = field(default_factory=list)
    payment_signals: list[PaymentClearedSignal] = field(default_factory=list)
    cancel_requested: bool = False
    cancel_reason: str | None = None
    next_window_open_utc: datetime | None = None
    window_closes_at_utc: datetime | None = None
    expires_at_utc: datetime | None = None
    signal_drain_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def to_progress_dto(self) -> RemoteDisconnectBatchProgressDto:
        return RemoteDisconnectBatchProgressDto(
            batch_id=self.batch_id,
            phase=self.phase.value,
            total_count=self.total_count,
            pending_async_count=self.pending_async_count,
            buffered_hes_signals=len(self.hes_signals),
            buffered_payment_signals=len(self.payment_signals),
            cancel_requested=self.cancel_requested,
            next_window_open_utc=self.next_window_open_utc,
            expires_at_utc=self.expires_at_utc,
        )

    def is_expired(self) -> bool:
        return self.expires_at_utc is not None and workflow.now() >= self.expires_at_utc

    def is_window_closed(self) -> bool:
        return self.window_closes_at_utc is not None and workflow.now() >= self.window_closes_at_utc


def standard_disconnect_retry_policy() -> RetryPolicy:
    return build_activity_retry_policy(
        initial_interval_seconds=1.0,
        maximum_interval_seconds=30.0,
        maximum_attempts=5,
    )


def should_continue_as_new() -> bool:
    info = workflow.info()
    return (
        info.is_continue_as_new_suggested()
        or info.get_current_history_length() >= DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS
    )


def build_continue_as_new_input(
    state: DisconnectBatchState,
    cmd: RemoteDisconnectBatchInput,
    *,
    batch_id: str,
    dispatched_phase_complete: bool,
) -> RemoteDisconnectBatchInput:
    return RemoteDisconnectBatchInput(
        raw_event_id=cmd.raw_event_id,
        correlation_id=cmd.correlation_id,
        trace_id=cmd.trace_id,
        endpoint_slug=cmd.endpoint_slug,
        event_name=cmd.event_name,
        bronze_uri=cmd.bronze_uri,
        source_transport=cmd.source_transport,
        policy_key=state.policy_key or cmd.policy_key,
        batch_id=batch_id,
        total_count=state.total_count,
        pending_async_count=state.pending_async_count,
        expires_at_utc=state.expires_at_utc,
        window_closes_at_utc=state.window_closes_at_utc,
        cancel_requested=state.cancel_requested,
        cancel_reason=state.cancel_reason,
        dispatched_phase_complete=dispatched_phase_complete,
        hes_signals_backlog=tuple(state.hes_signals),
        payment_signals_backlog=tuple(state.payment_signals),
    )


async def drain_buffered_signals(
    state: DisconnectBatchState,
    *,
    batch_id: str,
    correlation_id: str,
    max_batches: int = MAX_SIGNAL_DRAIN_BATCHES_PER_PASS,
) -> None:
    """Drain buffered HES & payment signals in bounded Claim-Check micro-batches."""
    async with state.signal_drain_lock:
        retry_policy = standard_disconnect_retry_policy()
        batches_run = 0
        while (state.hes_signals or state.payment_signals) and batches_run < max_batches:
            hes_slice = tuple(state.hes_signals[:MAX_SIGNALS_PER_ACTIVITY])
            del state.hes_signals[: len(hes_slice)]
            remaining_capacity = max(0, MAX_SIGNALS_PER_ACTIVITY - len(hes_slice))
            pay_slice = tuple(state.payment_signals[:remaining_capacity])
            del state.payment_signals[: len(pay_slice)]

            res: ProcessSignalsBatchResultDto = await workflow.execute_activity(
                ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
                ProcessSignalsBatchRequestDto(
                    batch_id=batch_id,
                    correlation_id=correlation_id,
                    hes_signals=hes_slice,
                    payment_signals=pay_slice,
                    now_utc=workflow.now(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=60),
                heartbeat_timeout=timedelta(seconds=20),
                retry_policy=retry_policy,
                result_type=ProcessSignalsBatchResultDto,
            )
            state.pending_async_count = res.remaining_async_count
            batches_run += 1


async def reconcile_signals_and_async_count(
    state: DisconnectBatchState,
    *,
    batch_id: str,
    correlation_id: str,
) -> int:
    """Drain any buffered signals and read authoritative remaining async count from DB."""
    if state.hes_signals or state.payment_signals:
        await drain_buffered_signals(
            state,
            batch_id=batch_id,
            correlation_id=correlation_id,
            max_batches=50,
        )
        return state.pending_async_count

    async with state.signal_drain_lock:
        res: ProcessSignalsBatchResultDto = await workflow.execute_activity(
            ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
            ProcessSignalsBatchRequestDto(
                batch_id=batch_id,
                correlation_id=correlation_id,
                hes_signals=(),
                payment_signals=(),
                now_utc=workflow.now(),
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(seconds=60),
            heartbeat_timeout=timedelta(seconds=20),
            retry_policy=standard_disconnect_retry_policy(),
            result_type=ProcessSignalsBatchResultDto,
        )
        state.pending_async_count = res.remaining_async_count
        return state.pending_async_count


async def trigger_continue_as_new(
    state: DisconnectBatchState,
    cmd: RemoteDisconnectBatchInput,
    *,
    batch_id: str,
    dispatched_phase_complete: bool,
) -> NoReturn:
    while len(state.hes_signals) + len(state.payment_signals) > MAX_SIGNALS_PER_ACTIVITY:
        await drain_buffered_signals(
            state,
            batch_id=batch_id,
            correlation_id=cmd.effective_correlation_id,
            max_batches=10,
        )
    workflow.continue_as_new(
        build_continue_as_new_input(
            state,
            cmd,
            batch_id=batch_id,
            dispatched_phase_complete=dispatched_phase_complete,
        )
    )


async def finalize_disconnect_batch(
    state: DisconnectBatchState,
    *,
    batch_id: str,
    policy_key: str,
    correlation_id: str,
    finalization_reason: FinalizationReason = FinalizationReason.TTL_EXPIRED,
    cancel_reason: str | None = None,
) -> RemoteDisconnectBatchOutcomeDto:
    state.phase = DisconnectBatchPhase.FINALIZING
    while state.hes_signals or state.payment_signals:
        await drain_buffered_signals(
            state,
            batch_id=batch_id,
            correlation_id=correlation_id,
            max_batches=50,
        )
    effective_reason = (
        FinalizationReason.CANCELLED
        if finalization_reason is FinalizationReason.CANCELLED or state.cancel_requested
        else finalization_reason
    )
    effective_cancel_reason = cancel_reason or state.cancel_reason
    final_res: FinalizeDisconnectBatchResultDto = await workflow.execute_activity(
        ACTIVITY_FINALIZE_DISCONNECT_BATCH,
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch_id,
            policy_key=policy_key,
            correlation_id=correlation_id,
            now_utc=workflow.now(),
            finalization_reason=effective_reason,
            cancel_reason=effective_cancel_reason,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(minutes=10),
        heartbeat_timeout=timedelta(seconds=30),
        retry_policy=standard_disconnect_retry_policy(),
        result_type=FinalizeDisconnectBatchResultDto,
    )
    while state.hes_signals or state.payment_signals:
        await drain_buffered_signals(
            state,
            batch_id=batch_id,
            correlation_id=correlation_id,
            max_batches=50,
        )
    state.phase = DisconnectBatchPhase.COMPLETED
    return RemoteDisconnectBatchOutcomeDto(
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
        callback_delivered=final_res.callback_delivered,
        callback_delivery_ledger_id=final_res.callback_delivery_ledger_id,
    )
