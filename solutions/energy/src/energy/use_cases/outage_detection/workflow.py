"""Deterministic Temporal scheduled workflow for Feeder/Transformer overdue outage escalation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow

from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

MAX_SWEEP_BATCH_LIMIT = 2000
MAX_SWEEP_CHUNKS_PER_RUN = 200
ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES = "energy.sweep_overdue_open_outages"


@dataclass(frozen=True)
class OutageEscalationSweepInput:
    """Validated input to OutageEscalationSweepWorkflow (Temporal Schedule every 2 min)."""

    escalation_threshold_seconds: int = 300
    batch_limit: int = 500
    max_chunks_per_run: int = 20
    lease_seconds: int = 120

    def __post_init__(self) -> None:
        if (
            isinstance(self.escalation_threshold_seconds, bool)
            or self.escalation_threshold_seconds < 1
        ):
            raise ValueError("escalation_threshold_seconds must be an int >= 1")
        if (
            isinstance(self.batch_limit, bool)
            or self.batch_limit < 1
            or self.batch_limit > MAX_SWEEP_BATCH_LIMIT
        ):
            raise ValueError(f"batch_limit must be between 1 and {MAX_SWEEP_BATCH_LIMIT}")
        if (
            isinstance(self.max_chunks_per_run, bool)
            or self.max_chunks_per_run < 1
            or self.max_chunks_per_run > MAX_SWEEP_CHUNKS_PER_RUN
        ):
            raise ValueError(f"max_chunks_per_run must be between 1 and {MAX_SWEEP_CHUNKS_PER_RUN}")
        if isinstance(self.lease_seconds, bool) or self.lease_seconds < 10:
            raise ValueError("lease_seconds must be an int >= 10")


@dataclass(frozen=True)
class OutageEscalationChunkResult:
    """Result of one bounded SKIP LOCKED overdue outage sweep chunk."""

    claimed_count: int
    feeder_groups_escalated: int
    single_outages_escalated: int


@dataclass(frozen=True)
class OutageEscalationSweepSummary:
    """Summary returned by OutageEscalationSweepWorkflow."""

    total_claimed: int
    total_feeder_groups: int
    total_single_outages: int
    chunks_executed: int
    has_more: bool = False


@workflow_tier(
    WorkflowTaskQueue.CRITICAL,
    required_activities=(ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,),
)
@workflow.defn(name="energy.OutageEscalationSweepWorkflow")
class OutageEscalationSweepWorkflow:
    """Periodic Feeder/Transformer outage escalation sweep (zero per-meter sleeping timers)."""

    @workflow.run
    async def run(self, cmd: OutageEscalationSweepInput) -> OutageEscalationSweepSummary:
        total_claimed = 0
        total_feeder_groups = 0
        total_single_outages = 0
        chunks_executed = 0
        has_more = False
        # Strictly shorter than cmd.lease_seconds so a lease cannot expire mid-activity.
        activity_timeout_s = max(5, min(90, cmd.lease_seconds - 5))
        heartbeat_timeout_s = max(5, min(30, activity_timeout_s))

        for _ in range(cmd.max_chunks_per_run):
            chunk: OutageEscalationChunkResult = await workflow.execute_activity(
                ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,
                cmd,
                task_queue=WorkflowTaskQueue.CRITICAL.value,
                start_to_close_timeout=timedelta(seconds=activity_timeout_s),
                heartbeat_timeout=timedelta(seconds=heartbeat_timeout_s),
                retry_policy=build_activity_retry_policy(maximum_attempts=3),
                result_type=OutageEscalationChunkResult,
            )
            chunks_executed += 1
            total_claimed += chunk.claimed_count
            total_feeder_groups += chunk.feeder_groups_escalated
            total_single_outages += chunk.single_outages_escalated
            if chunk.claimed_count == 0 or chunk.claimed_count < cmd.batch_limit:
                has_more = False
                break
            has_more = True

        return OutageEscalationSweepSummary(
            total_claimed=total_claimed,
            total_feeder_groups=total_feeder_groups,
            total_single_outages=total_single_outages,
            chunks_executed=chunks_executed,
            has_more=has_more,
        )


__all__ = [
    "ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES",
    "MAX_SWEEP_BATCH_LIMIT",
    "MAX_SWEEP_CHUNKS_PER_RUN",
    "OutageEscalationChunkResult",
    "OutageEscalationSweepInput",
    "OutageEscalationSweepSummary",
    "OutageEscalationSweepWorkflow",
]
