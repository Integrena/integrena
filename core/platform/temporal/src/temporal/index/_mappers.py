"""Pure ORM-to-DTO mappers and deterministic ordering helpers for ``temporal.index``."""

from __future__ import annotations

from collections.abc import Sequence

from temporal.index.models import (
    WorkflowExecutionIndexRecord,
    WorkflowScheduleIndexRecord,
)
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)


def parse_execution_status(raw: str) -> WorkflowExecutionStatus:
    """Parse a persisted status string into ``WorkflowExecutionStatus``, falling back to UNKNOWN."""
    try:
        return WorkflowExecutionStatus(raw)
    except ValueError:
        return WorkflowExecutionStatus.UNKNOWN


def escape_like_prefix(prefix: str) -> str:
    """Escape SQL LIKE wildcard characters so ``workflow_id_prefix`` matches literally."""
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def execution_record_to_summary(row: WorkflowExecutionIndexRecord) -> WorkflowExecutionSummary:
    """Explicit dot-notation mapper from ORM row to ``WorkflowExecutionSummary``."""
    return WorkflowExecutionSummary(
        workflow_id=row.workflow_id,
        run_id=row.run_id,
        workflow_type=row.workflow_type,
        status=parse_execution_status(row.status),
        task_queue=row.task_queue,
        start_time_utc=row.start_time_utc,
        close_time_utc=row.close_time_utc,
        execution_duration_ms=row.execution_duration_ms,
        history_length=row.history_length,
    )


def schedule_record_to_summary(row: WorkflowScheduleIndexRecord) -> WorkflowScheduleSummary:
    """Explicit dot-notation mapper from ORM row to ``WorkflowScheduleSummary``."""
    return WorkflowScheduleSummary(
        schedule_id=row.schedule_id,
        workflow_type=row.workflow_type,
        paused=row.paused,
        notes=row.notes,
        cadence_label=row.cadence_label,
        next_action_utc=row.next_action_utc,
        recent_action_count=row.recent_action_count,
    )


def deduplicate_sorted_executions(
    executions: Sequence[WorkflowExecutionSummary],
) -> list[WorkflowExecutionSummary]:
    """Deduplicate by ``workflow_id`` and sort ascending for deadlock-free bulk upserts."""
    by_id: dict[str, WorkflowExecutionSummary] = {}
    for item in executions:
        clean_id = item.workflow_id.strip()
        if clean_id:
            by_id[clean_id] = item
    return [by_id[wf_id] for wf_id in sorted(by_id)]


def deduplicate_sorted_schedules(
    schedules: Sequence[WorkflowScheduleSummary],
) -> list[WorkflowScheduleSummary]:
    """Deduplicate by ``schedule_id`` and sort ascending for deadlock-free bulk upserts."""
    by_id: dict[str, WorkflowScheduleSummary] = {}
    for item in schedules:
        clean_id = item.schedule_id.strip()
        if clean_id:
            by_id[clean_id] = item
    return [by_id[sched_id] for sched_id in sorted(by_id)]


__all__ = [
    "deduplicate_sorted_executions",
    "deduplicate_sorted_schedules",
    "escape_like_prefix",
    "execution_record_to_summary",
    "parse_execution_status",
    "schedule_record_to_summary",
]
