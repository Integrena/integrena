"""Pure in-memory typed Port Fake implementing ``WorkflowIndexReadPort`` & ``WorkflowIndexWritePort``."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from seedwork import DomainError, Result
from temporal.index.ports import (
    CatalogLatestLookupSpec,
    ScheduleSnapshotMode,
    WorkflowIndexReadPort,
    WorkflowIndexWritePort,
)
from temporal.inspector import (
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)


class InMemoryWorkflowIndexSource:
    """Deterministic in-memory ``WorkflowIndexSourcePort`` fake for syncer unit tests."""

    def __init__(self) -> None:
        self.execution_pages: list[WorkflowExecutionPage] = [
            WorkflowExecutionPage(items=(), next_page_token=None)
        ]
        self.schedule_pages: list[WorkflowSchedulePage] = [
            WorkflowSchedulePage(items=(), next_page_token=None)
        ]
        self.execution_error: DomainError | None = None
        self.delay_seconds: float = 0.0
        self.seen_queries: list[str | None] = []
        self.execution_calls = 0
        self.schedule_calls = 0

    async def list_executions_page(
        self, *, extra_query: str | None, page_size: int, next_page_token: str | None
    ) -> Result[WorkflowExecutionPage, DomainError]:
        _ = page_size
        self.execution_calls += 1
        self.seen_queries.append(extra_query)
        if self.delay_seconds > 0:
            await asyncio.sleep(self.delay_seconds)
        if self.execution_error is not None:
            return Result.fail(self.execution_error)
        idx = int(next_page_token) if next_page_token is not None else 0
        return Result.ok(self.execution_pages[idx])

    async def list_schedules_page(
        self, *, page_size: int, next_page_token: str | None
    ) -> Result[WorkflowSchedulePage, DomainError]:
        _ = page_size
        self.schedule_calls += 1
        idx = int(next_page_token) if next_page_token is not None else 0
        return Result.ok(self.schedule_pages[idx])


class InMemoryWorkflowIndex(WorkflowIndexReadPort, WorkflowIndexWritePort):
    """Deterministic in-memory ``WorkflowIndex`` Port Fake for unit & API tests."""

    def __init__(self) -> None:
        self.executions: dict[str, WorkflowExecutionSummary] = {}
        self.schedules: dict[str, WorkflowScheduleSummary] = {}
        self.leader_id: str | None = None
        self.lease_expires_at: datetime | None = None
        self.cursor_utc: datetime | None = None
        self.fail_reads: DomainError | None = None
        self.fail_writes: DomainError | None = None
        self.fail_upsert_executions: DomainError | None = None
        self.fail_sync_schedules: DomainError | None = None

    async def get_latest_executions_for_catalog(
        self,
        specs: Sequence[CatalogLatestLookupSpec],
    ) -> Result[dict[str, WorkflowExecutionSummary], DomainError]:
        if self.fail_reads is not None:
            return Result.fail(self.fail_reads)
        out: dict[str, WorkflowExecutionSummary] = {}
        for spec in specs:
            matches = [
                row
                for row in self.executions.values()
                if row.workflow_type == spec.workflow_type
                and (
                    spec.workflow_id_prefix is None
                    or row.workflow_id.startswith(spec.workflow_id_prefix)
                )
            ]
            matches.sort(
                key=lambda item: (
                    item.start_time_utc or datetime.min.replace(tzinfo=UTC),
                    item.workflow_id,
                ),
                reverse=True,
            )
            if matches:
                out[spec.key] = matches[0]
        return Result.ok(out)

    async def get_execution_by_id(
        self, workflow_id: str
    ) -> Result[WorkflowExecutionSummary | None, DomainError]:
        if self.fail_reads is not None:
            return Result.fail(self.fail_reads)
        return Result.ok(self.executions.get(workflow_id.strip()))

    async def list_executions(
        self,
        *,
        workflow_type: str | None = None,
        match_filters: Sequence[tuple[str, str | None]] | None = None,
        status: WorkflowExecutionStatus | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Result[tuple[WorkflowExecutionSummary, ...], DomainError]:
        if self.fail_reads is not None:
            return Result.fail(self.fail_reads)
        rows = list(self.executions.values())
        if match_filters:
            clean_filters = [
                (wf_type.strip(), wf_prefix.strip() if wf_prefix and wf_prefix.strip() else None)
                for wf_type, wf_prefix in match_filters
                if wf_type.strip()
            ]
            rows = [
                r
                for r in rows
                if any(
                    r.workflow_type == f_type
                    and (f_prefix is None or r.workflow_id.startswith(f_prefix))
                    for f_type, f_prefix in clean_filters
                )
            ]
        elif workflow_type and workflow_type.strip():
            rows = [r for r in rows if r.workflow_type == workflow_type.strip()]
        if status is not None:
            rows = [r for r in rows if r.status is status]
        if task_queue and task_queue.strip():
            rows = [r for r in rows if r.task_queue == task_queue.strip()]
        if workflow_id_prefix and workflow_id_prefix.strip():
            rows = [r for r in rows if r.workflow_id.startswith(workflow_id_prefix.strip())]
        rows.sort(
            key=lambda item: (
                item.start_time_utc or datetime.min.replace(tzinfo=UTC),
                item.workflow_id,
            ),
            reverse=True,
        )
        safe_offset = max(0, offset)
        safe_limit = max(1, min(limit, 100))
        return Result.ok(tuple(rows[safe_offset : safe_offset + safe_limit]))

    async def list_schedules(
        self, *, limit: int = 500
    ) -> Result[tuple[WorkflowScheduleSummary, ...], DomainError]:
        if self.fail_reads is not None:
            return Result.fail(self.fail_reads)
        ordered = sorted(self.schedules.values(), key=lambda s: s.schedule_id)
        return Result.ok(tuple(ordered[:limit]))

    async def get_catalog_snapshot(
        self,
        specs: Sequence[CatalogLatestLookupSpec],
        *,
        schedule_limit: int = 500,
    ) -> Result[
        tuple[tuple[WorkflowScheduleSummary, ...], dict[str, WorkflowExecutionSummary]],
        DomainError,
    ]:
        sched_res = await self.list_schedules(limit=schedule_limit)
        if sched_res.is_err:
            return Result.fail(sched_res.unwrap_err())
        latest_res = await self.get_latest_executions_for_catalog(specs)
        if latest_res.is_err:
            return Result.fail(latest_res.unwrap_err())
        return Result.ok((sched_res.unwrap(), latest_res.unwrap()))

    async def upsert_executions(
        self,
        executions: Sequence[WorkflowExecutionSummary],
        *,
        synced_at_utc: datetime,
    ) -> Result[int, DomainError]:
        _ = synced_at_utc
        err = self.fail_upsert_executions or self.fail_writes
        if err is not None:
            return Result.fail(err)
        for item in executions:
            self.executions[item.workflow_id] = item
        return Result.ok(len(executions))

    async def insert_execution_if_absent(
        self,
        execution: WorkflowExecutionSummary,
        *,
        synced_at_utc: datetime,
    ) -> Result[bool, DomainError]:
        _ = synced_at_utc
        if self.fail_writes is not None:
            return Result.fail(self.fail_writes)
        if execution.workflow_id in self.executions:
            return Result.ok(False)
        self.executions[execution.workflow_id] = execution
        return Result.ok(True)

    async def update_execution_status(
        self,
        *,
        workflow_id: str,
        status: WorkflowExecutionStatus,
        close_time_utc: datetime,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        _ = synced_at_utc
        if self.fail_writes is not None:
            return Result.fail(self.fail_writes)
        existing = self.executions.get(workflow_id)
        if existing is not None:
            self.executions[workflow_id] = WorkflowExecutionSummary(
                workflow_id=existing.workflow_id,
                run_id=existing.run_id,
                workflow_type=existing.workflow_type,
                status=status,
                task_queue=existing.task_queue,
                start_time_utc=existing.start_time_utc,
                close_time_utc=close_time_utc,
                execution_duration_ms=existing.execution_duration_ms,
                history_length=existing.history_length,
            )
        return Result.ok(None)

    async def sync_schedules_snapshot(
        self,
        schedules: Sequence[WorkflowScheduleSummary],
        *,
        synced_at_utc: datetime,
        mode: ScheduleSnapshotMode = ScheduleSnapshotMode.REPLACE_ALL,
    ) -> Result[int, DomainError]:
        _ = synced_at_utc
        err = self.fail_sync_schedules or self.fail_writes
        if err is not None:
            return Result.fail(err)
        if mode is ScheduleSnapshotMode.REPLACE_ALL:
            self.schedules = {s.schedule_id: s for s in schedules}
        else:
            for s in schedules:
                self.schedules[s.schedule_id] = s
        return Result.ok(len(schedules))

    async def upsert_schedule_summary(
        self,
        schedule: WorkflowScheduleSummary,
        *,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        _ = synced_at_utc
        if self.fail_writes is not None:
            return Result.fail(self.fail_writes)
        self.schedules[schedule.schedule_id] = schedule
        return Result.ok(None)

    async def set_schedule_paused(
        self,
        *,
        schedule_id: str,
        paused: bool,
        notes: str | None,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        _ = synced_at_utc
        if self.fail_writes is not None:
            return Result.fail(self.fail_writes)
        existing = self.schedules.get(schedule_id)
        if existing is not None:
            self.schedules[schedule_id] = WorkflowScheduleSummary(
                schedule_id=existing.schedule_id,
                workflow_type=existing.workflow_type,
                paused=paused,
                notes=notes,
                cadence_label=existing.cadence_label,
                next_action_utc=existing.next_action_utc,
                recent_action_count=existing.recent_action_count,
            )
        return Result.ok(None)

    async def delete_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        if self.fail_writes is not None:
            return Result.fail(self.fail_writes)
        self.schedules.pop(schedule_id, None)
        return Result.ok(None)

    async def try_acquire_leader_lease(
        self,
        *,
        namespace: str,
        leader_id: str,
        now_utc: datetime,
        lease_seconds: float,
    ) -> Result[bool, DomainError]:
        _ = namespace
        if (
            self.leader_id is None
            or self.leader_id == leader_id
            or (self.lease_expires_at is not None and self.lease_expires_at <= now_utc)
        ):
            self.leader_id = leader_id
            self.lease_expires_at = now_utc + timedelta(seconds=lease_seconds)
            return Result.ok(True)
        return Result.ok(False)

    async def get_visibility_cursor(
        self, *, namespace: str
    ) -> Result[datetime | None, DomainError]:
        _ = namespace
        return Result.ok(self.cursor_utc)

    async def advance_visibility_cursor(
        self,
        *,
        namespace: str,
        leader_id: str,
        cursor_utc: datetime,
        updated_at_utc: datetime,
    ) -> Result[None, DomainError]:
        _ = (namespace, updated_at_utc)
        if self.leader_id == leader_id:
            self.cursor_utc = cursor_utc
        return Result.ok(None)


__all__ = ["InMemoryWorkflowIndex", "InMemoryWorkflowIndexSource"]
