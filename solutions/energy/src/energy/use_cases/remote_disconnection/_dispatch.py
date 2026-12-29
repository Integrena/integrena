"""Deterministic window-gate waiting and rate-paced HES group dispatch helpers."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy.domain.rules import WindowDecisionKind
from energy.use_cases.remote_disconnection._helpers import (
    MAX_WINDOW_DEFERRAL_ITERATIONS,
    DisconnectBatchState,
    drain_buffered_signals,
    should_continue_as_new,
    standard_disconnect_retry_policy,
    trigger_continue_as_new,
)
from energy.use_cases.remote_disconnection.contracts import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    DisconnectBatchPhase,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    FinalizationReason,
    HesDispatchGroupDto,
    RemoteDisconnectBatchInput,
)
from temporal.contracts import WorkflowTaskQueue, egress_task_queue
from temporal.errors import build_activity_retry_policy


async def await_disconnect_window_gate(
    state: DisconnectBatchState,
    cmd: RemoteDisconnectBatchInput,
    *,
    batch_id: str,
) -> FinalizationReason | None:
    """Wait until disconnect policy window opens, returning a terminal reason if aborted."""
    standard_retry = standard_disconnect_retry_policy()
    state.phase = DisconnectBatchPhase.WAITING_WINDOW
    for _ in range(MAX_WINDOW_DEFERRAL_ITERATIONS):
        if state.cancel_requested:
            return FinalizationReason.CANCELLED
        if state.payment_signals or state.hes_signals:
            await drain_buffered_signals(
                state, batch_id=batch_id, correlation_id=cmd.effective_correlation_id
            )

        window_res: EvaluateBatchWindowResultDto = await workflow.execute_activity(
            ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
            EvaluateBatchWindowRequestDto(
                batch_id=batch_id,
                policy_key=state.policy_key,
                now_utc=workflow.now(),
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(seconds=30),
            heartbeat_timeout=timedelta(seconds=20),
            retry_policy=standard_retry,
            result_type=EvaluateBatchWindowResultDto,
        )
        if window_res.expires_at_utc is not None:
            state.expires_at_utc = window_res.expires_at_utc

        if window_res.decision == WindowDecisionKind.ALLOWED_NOW.value:
            state.next_window_open_utc = None
            state.window_closes_at_utc = window_res.window_closes_at_utc
            return None

        if (
            window_res.decision == WindowDecisionKind.EXPIRED_BEFORE_WINDOW.value
            or window_res.next_open_utc is None
        ):
            return FinalizationReason.EXPIRED_BEFORE_WINDOW

        target_open = window_res.next_open_utc
        state.next_window_open_utc = target_open
        while True:
            if state.cancel_requested:
                return FinalizationReason.CANCELLED
            if state.payment_signals or state.hes_signals:
                await drain_buffered_signals(
                    state, batch_id=batch_id, correlation_id=cmd.effective_correlation_id
                )
                if should_continue_as_new():
                    await trigger_continue_as_new(
                        state, cmd, batch_id=batch_id, dispatched_phase_complete=False
                    )
            remaining_s = (target_open - workflow.now()).total_seconds()
            if remaining_s <= 0.0:
                break
            try:
                await workflow.wait_condition(
                    lambda: (
                        state.cancel_requested
                        or bool(state.payment_signals)
                        or bool(state.hes_signals)
                    ),
                    timeout=timedelta(seconds=remaining_s),
                )
            except TimeoutError:
                break

    return FinalizationReason.EXPIRED_BEFORE_WINDOW


async def _wait_chunk_pace(
    state: DisconnectBatchState,
    *,
    batch_id: str,
    correlation_id: str,
    processed_count: int,
    max_commands_per_min: int,
) -> bool:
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
        if state.payment_signals or state.hes_signals:
            await drain_buffered_signals(state, batch_id=batch_id, correlation_id=correlation_id)
            continue
        remaining_pace = (pace_deadline - workflow.now()).total_seconds()
        if remaining_pace <= 0.0:
            return False
        try:
            await workflow.wait_condition(
                lambda: (
                    state.cancel_requested or bool(state.payment_signals) or bool(state.hes_signals)
                ),
                timeout=timedelta(seconds=remaining_pace),
            )
        except TimeoutError:
            return False


async def dispatch_hes_group(
    state: DisconnectBatchState,
    *,
    batch_id: str,
    correlation_id: str,
    group: HesDispatchGroupDto,
    chunk_size: int,
) -> tuple[int, int, bool, bool]:
    """Dispatch one vendor HES group sequentially in rate-paced Claim-Check chunks."""
    task_queue = egress_task_queue(group.hes_vendor)
    retry_policy = build_activity_retry_policy(
        initial_interval_seconds=1.0,
        maximum_interval_seconds=30.0,
        maximum_attempts=4,
    )
    async_total = 0
    sync_total = 0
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
        if state.payment_signals or state.hes_signals:
            await drain_buffered_signals(state, batch_id=batch_id, correlation_id=correlation_id)
            if state.cancel_requested or state.is_expired():
                break
            if state.is_window_closed():
                paused_for_window = True
                break
        if should_continue_as_new():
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
                now_utc=workflow.now(),
            ),
            task_queue=task_queue,
            start_to_close_timeout=timedelta(seconds=120),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=retry_policy,
            result_type=DispatchHesChunkResultDto,
        )
        async_total += chunk_res.async_dispatched_count
        sync_total += chunk_res.sync_terminal_count + chunk_res.failed_count

        if not chunk_res.has_more or chunk_res.processed_count == 0:
            break

        if not state.cancel_requested and not state.is_expired() and group.max_commands_per_min > 0:
            paused_for_window = await _wait_chunk_pace(
                state,
                batch_id=batch_id,
                correlation_id=correlation_id,
                processed_count=chunk_res.processed_count,
                max_commands_per_min=group.max_commands_per_min,
            )
            if paused_for_window:
                break

    return async_total, sync_total, paused_for_window, needs_can
