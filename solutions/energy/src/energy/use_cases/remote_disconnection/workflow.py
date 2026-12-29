"""100% deterministic Temporal workflow for Credit-Driven Remote Meter Disconnection.

Transport-agnostic across Webhook and Kafka ingress/egress, DB-policy & calendar gated,
supporting both synchronous and asynchronous HES execution, streaming or aggregated MDM
callbacks, mid-wait payment clearance signals, operator cancellation, TTL expiry with
best-effort HES cancellation, and bounded-history Continue-As-New.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow

from energy.use_cases.remote_disconnection._dispatch import (
    await_disconnect_window_gate,
    dispatch_hes_group,
)
from energy.use_cases.remote_disconnection._helpers import (
    MAX_WINDOW_DEFERRAL_ITERATIONS,
    DisconnectBatchState,
    drain_buffered_signals,
    finalize_disconnect_batch,
    reconcile_signals_and_async_count,
    should_continue_as_new,
    standard_disconnect_retry_policy,
    trigger_continue_as_new,
)
from energy.use_cases.remote_disconnection.contracts import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_INIT_DISCONNECT_BATCH,
    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
    ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
    REMOTE_DISCONNECT_WORKFLOW_NAME,
    SIGNAL_CANCEL_BATCH,
    SIGNAL_HES_COMMAND_RESULT,
    SIGNAL_PAYMENT_CLEARED,
    CancelDisconnectBatchSignal,
    DisconnectBatchPhase,
    FinalizationReason,
    HesCommandResultSignal,
    HesDispatchGroupDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PaymentClearedSignal,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
    RemoteDisconnectBatchInput,
    RemoteDisconnectBatchOutcomeDto,
    RemoteDisconnectBatchProgressDto,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import workflow_tier

_MAX_CONCURRENT_HES_GROUPS = 12


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(
        ACTIVITY_INIT_DISCONNECT_BATCH,
        ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
        ACTIVITY_PLAN_DISCONNECT_DISPATCH,
        ACTIVITY_DISPATCH_HES_CHUNK,
        ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
        ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ),
)
@workflow.defn(name=REMOTE_DISCONNECT_WORKFLOW_NAME)
class RemoteDisconnectBatchWorkflow:
    """Durable multi-meter credit-driven remote disconnect orchestrator."""

    def __init__(self) -> None:
        self._state = DisconnectBatchState()

    @workflow.signal(name=SIGNAL_HES_COMMAND_RESULT)
    def on_hes_command_result(self, signal: HesCommandResultSignal) -> None:
        """Buffer an asynchronous HES command outcome Claim-Check signal."""
        self._state.hes_signals.append(signal)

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
    def get_progress(self) -> RemoteDisconnectBatchProgressDto:
        """Return live orchestration state for operator and cockpit observability."""
        return self._state.to_progress_dto()

    async def _run_dispatch_cycles(
        self,
        cmd: RemoteDisconnectBatchInput,
        *,
        batch_id: str,
    ) -> RemoteDisconnectBatchOutcomeDto | None:
        state = self._state
        standard_retry = standard_disconnect_retry_policy()
        for _ in range(MAX_WINDOW_DEFERRAL_ITERATIONS):
            abort_reason = await await_disconnect_window_gate(state, cmd, batch_id=batch_id)
            if abort_reason is not None:
                return await finalize_disconnect_batch(
                    state,
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    correlation_id=cmd.effective_correlation_id,
                    finalization_reason=abort_reason,
                    cancel_reason=state.cancel_reason,
                )

            state.phase = DisconnectBatchPhase.PLANNING
            if state.payment_signals or state.hes_signals:
                await drain_buffered_signals(
                    state, batch_id=batch_id, correlation_id=cmd.effective_correlation_id
                )
            plan_res: PlanDispatchResultDto = await workflow.execute_activity(
                ACTIVITY_PLAN_DISCONNECT_DISPATCH,
                PlanDispatchRequestDto(
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    correlation_id=cmd.effective_correlation_id,
                    now_utc=workflow.now(),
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
            ) -> tuple[int, int, bool, bool]:
                async with gate:
                    return await dispatch_hes_group(
                        state,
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
            any_paused_for_window = False
            any_needs_can = False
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
                _async_cnt, _sync_cnt, paused_win, group_can = outcome
                any_paused_for_window = any_paused_for_window or paused_win
                any_needs_can = any_needs_can or group_can

            await reconcile_signals_and_async_count(
                state, batch_id=batch_id, correlation_id=cmd.effective_correlation_id
            )

            if any_needs_can and not state.cancel_requested and not state.is_expired():
                await trigger_continue_as_new(
                    state, cmd, batch_id=batch_id, dispatched_phase_complete=False
                )
            if any_paused_for_window and not state.cancel_requested and not state.is_expired():
                continue
            break
        return None

    @workflow.run
    async def run(self, cmd: RemoteDisconnectBatchInput) -> RemoteDisconnectBatchOutcomeDto:
        state = self._state
        state.policy_key = cmd.policy_key
        if cmd.hes_signals_backlog:
            state.hes_signals.extend(cmd.hes_signals_backlog)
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
                    endpoint_slug=cmd.endpoint_slug,
                    bronze_uri=cmd.bronze_uri,
                    source_transport=cmd.source_transport,
                    policy_key=cmd.policy_key,
                    now_utc=workflow.now(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=60),
                heartbeat_timeout=timedelta(seconds=20),
                retry_policy=standard_disconnect_retry_policy(),
                result_type=InitializeBatchResultDto,
            )
            batch_id = init_res.batch_id
            state.batch_id = batch_id
            state.policy_key = init_res.policy_key
            state.total_count = init_res.total_count
            state.expires_at_utc = init_res.expires_at_utc
            if init_res.already_terminal:
                return await finalize_disconnect_batch(
                    state,
                    batch_id=batch_id,
                    policy_key=state.policy_key,
                    correlation_id=cmd.effective_correlation_id,
                    finalization_reason=FinalizationReason.COMPLETED,
                )
        else:
            batch_id = cmd.batch_id
            state.batch_id = batch_id
            state.total_count = cmd.total_count
            state.pending_async_count = cmd.pending_async_count
            state.expires_at_utc = cmd.expires_at_utc
            state.window_closes_at_utc = cmd.window_closes_at_utc

        if not cmd.dispatched_phase_complete:
            early_outcome = await self._run_dispatch_cycles(cmd, batch_id=batch_id)
            if early_outcome is not None:
                return early_outcome

        state.phase = DisconnectBatchPhase.AWAITING_CALLBACKS
        while state.pending_async_count > 0 and not state.cancel_requested:
            if state.hes_signals or state.payment_signals:
                await drain_buffered_signals(
                    state, batch_id=batch_id, correlation_id=cmd.effective_correlation_id
                )
                if state.pending_async_count <= 0:
                    break
                if should_continue_as_new():
                    await trigger_continue_as_new(
                        state, cmd, batch_id=batch_id, dispatched_phase_complete=True
                    )

            if state.expires_at_utc is not None:
                remaining_s = (state.expires_at_utc - workflow.now()).total_seconds()
                if remaining_s <= 0.0:
                    break
                wait_timeout: timedelta | None = timedelta(seconds=remaining_s)
            else:
                wait_timeout = timedelta(hours=4)

            try:
                await workflow.wait_condition(
                    lambda: (
                        state.cancel_requested
                        or bool(state.hes_signals)
                        or bool(state.payment_signals)
                    ),
                    timeout=wait_timeout,
                )
            except TimeoutError:
                break

        if state.cancel_requested:
            stage6_reason = FinalizationReason.CANCELLED
        elif state.pending_async_count <= 0 and not state.is_expired():
            stage6_reason = FinalizationReason.COMPLETED
        else:
            stage6_reason = FinalizationReason.TTL_EXPIRED
        return await finalize_disconnect_batch(
            state,
            batch_id=batch_id,
            policy_key=state.policy_key,
            correlation_id=cmd.effective_correlation_id,
            finalization_reason=stage6_reason,
            cancel_reason=state.cancel_reason,
        )
