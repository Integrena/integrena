"""Optimistic PostgreSQL CQRS write-through helpers for TemporalOpsAdapter mutations."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import structlog

from security import scrub_string_value
from temporal import WorkflowExecutionStatus, WorkflowExecutionSummary, WorkflowScheduleSummary
from temporal.index import WorkflowIndexWritePort

logger = structlog.get_logger(__name__)


async def record_started_workflow(
    writer: WorkflowIndexWritePort | None,
    *,
    workflow_id: str,
    workflow_type: str,
    task_queue: str,
    now_utc: datetime,
) -> None:
    """Best-effort optimistic upsert of a newly started RUNNING workflow into the CQRS index."""
    if writer is None or not workflow_id.strip():
        return
    now = now_utc.astimezone(UTC)
    summary = WorkflowExecutionSummary(
        workflow_id=workflow_id.strip(),
        run_id="",
        workflow_type=workflow_type,
        status=WorkflowExecutionStatus.RUNNING,
        task_queue=task_queue,
        start_time_utc=now,
        close_time_utc=None,
        execution_duration_ms=None,
        history_length=0,
    )
    res = await writer.insert_execution_if_absent(summary, synced_at_utc=now)
    if res.is_err:
        err = res.unwrap_err()
        logger.error(
            "workflow_index_write_through_start_failed",
            workflow_id=workflow_id,
            workflow_type=workflow_type,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )


async def record_workflow_terminal_status(
    writer: WorkflowIndexWritePort | None,
    *,
    workflow_id: str,
    status: WorkflowExecutionStatus,
    now_utc: datetime,
) -> None:
    """Best-effort optimistic status update when an operator cancels or terminates a workflow."""
    if writer is None or not workflow_id.strip():
        return
    now = now_utc.astimezone(UTC)
    res = await writer.update_execution_status(
        workflow_id=workflow_id.strip(),
        status=status,
        close_time_utc=now,
        synced_at_utc=now,
    )
    if res.is_err:
        err = res.unwrap_err()
        logger.error(
            "workflow_index_write_through_status_failed",
            workflow_id=workflow_id,
            status=status.value,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )


async def record_schedule_upserted(
    writer: WorkflowIndexWritePort | None,
    *,
    schedule_id: str,
    workflow_type: str,
    cadence_label: str,
    now_utc: datetime,
) -> None:
    """Best-effort optimistic upsert when a sync schedule is created or updated."""
    if writer is None or not schedule_id.strip():
        return
    now = now_utc.astimezone(UTC)
    summary = WorkflowScheduleSummary(
        schedule_id=schedule_id.strip(),
        workflow_type=workflow_type,
        paused=False,
        notes=None,
        cadence_label=cadence_label,
        next_action_utc=None,
        recent_action_count=0,
    )
    res = await writer.upsert_schedule_summary(summary, synced_at_utc=now)
    if res.is_err:
        err = res.unwrap_err()
        logger.error(
            "workflow_index_write_through_schedule_upsert_failed",
            schedule_id=schedule_id,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )


async def record_schedule_paused(
    writer: WorkflowIndexWritePort | None,
    *,
    schedule_id: str,
    paused: bool,
    note: str,
    now_utc: datetime,
) -> None:
    """Best-effort optimistic update when an operator pauses or unpauses a schedule."""
    if writer is None or not schedule_id.strip():
        return
    res = await writer.set_schedule_paused(
        schedule_id=schedule_id.strip(),
        paused=paused,
        notes=note.strip() or None,
        synced_at_utc=now_utc.astimezone(UTC),
    )
    if res.is_err:
        err = res.unwrap_err()
        logger.error(
            "workflow_index_write_through_schedule_pause_failed",
            schedule_id=schedule_id,
            paused=paused,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )


async def record_schedule_deleted(
    writer: WorkflowIndexWritePort | None,
    *,
    schedule_id: str,
) -> None:
    """Best-effort optimistic delete when a sync schedule is removed."""
    if writer is None or not schedule_id.strip():
        return
    res = await writer.delete_schedule(schedule_id=schedule_id.strip())
    if res.is_err:
        err = res.unwrap_err()
        logger.error(
            "workflow_index_write_through_schedule_delete_failed",
            schedule_id=schedule_id,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )


class TemporalIndexWriteThrough:
    """Cohesive optimistic write-through collaborator bound to a writer, clock, and task queue."""

    def __init__(
        self,
        *,
        writer: WorkflowIndexWritePort | None,
        default_task_queue: str,
        clock: Callable[[], datetime],
    ) -> None:
        self._writer = writer
        self._default_task_queue = default_task_queue
        self._clock = clock

    async def note_started(
        self, workflow_id: str, workflow_type: str | None, task_queue: str | None = None
    ) -> None:
        if workflow_type:
            await record_started_workflow(
                self._writer,
                workflow_id=workflow_id,
                workflow_type=workflow_type,
                task_queue=task_queue or self._default_task_queue,
                now_utc=self._clock(),
            )

    async def note_terminal(self, workflow_id: str, status: WorkflowExecutionStatus) -> None:
        await record_workflow_terminal_status(
            self._writer, workflow_id=workflow_id, status=status, now_utc=self._clock()
        )

    async def note_schedule_upserted(
        self, schedule_id: str, workflow_type: str | None, cadence_label: str
    ) -> None:
        if workflow_type:
            await record_schedule_upserted(
                self._writer,
                schedule_id=schedule_id,
                workflow_type=workflow_type,
                cadence_label=cadence_label,
                now_utc=self._clock(),
            )

    async def note_schedule_paused(self, schedule_id: str, *, paused: bool, note: str) -> None:
        await record_schedule_paused(
            self._writer, schedule_id=schedule_id, paused=paused, note=note, now_utc=self._clock()
        )

    async def note_schedule_deleted(self, schedule_id: str) -> None:
        await record_schedule_deleted(self._writer, schedule_id=schedule_id)


__all__ = [
    "TemporalIndexWriteThrough",
    "record_schedule_deleted",
    "record_schedule_paused",
    "record_schedule_upserted",
    "record_started_workflow",
    "record_workflow_terminal_status",
]
