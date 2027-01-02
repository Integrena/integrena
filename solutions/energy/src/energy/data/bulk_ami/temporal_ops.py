"""Energy Temporal stage-replay trigger adapter (FastAPI-free, zero sleeping-workflow queries)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from replay import ReplayKind
from runtime.read_model_contracts import ReplayWorkflowDispatcherPort
from seedwork import DomainError, JsonDict, Result, TransientError


@dataclass(frozen=True)
class LiveExtractionProgressDto:
    """Slice-level progress snapshot computed directly from PostgreSQL ExtractionSlice rows."""

    correlation_id: str
    total_slices: int
    dispatched_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int


class EnergyTemporalOpsPort(Protocol):
    """Energy outbound port triggering Stage-0 slice replay and Stage-2 quarantine reprocess."""

    async def trigger_slice_replay(
        self,
        *,
        job_id: str,
        slice_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]: ...

    async def trigger_quarantine_reprocess(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        actor_subject: str,
        reason: str,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]: ...


class EnergyTemporalOpsAdapter(EnergyTemporalOpsPort):
    """Energy adapter composing generic Layer-1 ReplayWorkflowDispatcherPort."""

    def __init__(
        self,
        *,
        replay_dispatcher: ReplayWorkflowDispatcherPort | None,
    ) -> None:
        self._replay_dispatcher = replay_dispatcher

    async def trigger_slice_replay(
        self,
        *,
        job_id: str,
        slice_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self._replay_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Configure ReplayWorkflowDispatcherPort on ApiHostContext.",
                )
            )
        return await self._replay_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.SLICE_REPLAY.value,
            target_id=slice_id,
            correlation_id=correlation_id or job_id,
            actor_subject=actor_subject,
            reason=reason,
            trace_id=trace_id,
            payload_override=payload_override,
        )

    async def trigger_quarantine_reprocess(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        actor_subject: str,
        reason: str,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self._replay_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Configure ReplayWorkflowDispatcherPort on ApiHostContext.",
                )
            )
        return await self._replay_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
            target_id=batch_id,
            correlation_id=batch_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=quarantine_uri,
            trace_id=trace_id,
            payload_override=payload_override,
        )


__all__ = [
    "EnergyTemporalOpsAdapter",
    "EnergyTemporalOpsPort",
    "LiveExtractionProgressDto",
]
