"""Session-per-operation ``SessionProviderPort`` wrapper for ``SqlAlchemyWorkflowIndexRepository``."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result
from temporal.index.ports import (
    CatalogLatestLookupSpec,
    ScheduleSnapshotMode,
    WorkflowIndexReadPort,
    WorkflowIndexWritePort,
)
from temporal.index.repository import SqlAlchemyWorkflowIndexRepository
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)


class DatabaseProviderWorkflowIndexRepository(WorkflowIndexReadPort, WorkflowIndexWritePort):
    """Session-per-operation CQRS repository backed by ``SessionProviderPort``."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_latest_executions_for_catalog(
        self,
        specs: Sequence[CatalogLatestLookupSpec],
    ) -> Result[dict[str, WorkflowExecutionSummary], DomainError]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).get_latest_executions_for_catalog(specs),
        )

    async def list_schedules(
        self,
        *,
        limit: int = 500,
    ) -> Result[tuple[WorkflowScheduleSummary, ...], DomainError]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).list_schedules(limit=limit),
        )

    async def get_catalog_snapshot(
        self,
        specs: Sequence[CatalogLatestLookupSpec],
        *,
        schedule_limit: int = 500,
    ) -> Result[
        tuple[tuple[WorkflowScheduleSummary, ...], dict[str, WorkflowExecutionSummary]],
        DomainError,
    ]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).get_catalog_snapshot(
                specs, schedule_limit=schedule_limit
            ),
        )

    async def get_execution_by_id(
        self, workflow_id: str
    ) -> Result[WorkflowExecutionSummary | None, DomainError]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).get_execution_by_id(workflow_id),
        )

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
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).list_executions(
                workflow_type=workflow_type,
                match_filters=match_filters,
                status=status,
                task_queue=task_queue,
                workflow_id_prefix=workflow_id_prefix,
                limit=limit,
                offset=offset,
            ),
        )

    async def upsert_executions(
        self,
        executions: Sequence[WorkflowExecutionSummary],
        *,
        synced_at_utc: datetime,
    ) -> Result[int, DomainError]:
        if not executions:
            return Result.ok(0)
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).upsert_executions(
                executions, synced_at_utc=synced_at_utc
            ),
        )

    async def insert_execution_if_absent(
        self,
        execution: WorkflowExecutionSummary,
        *,
        synced_at_utc: datetime,
    ) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).insert_execution_if_absent(
                execution, synced_at_utc=synced_at_utc
            ),
        )

    async def update_execution_status(
        self,
        *,
        workflow_id: str,
        status: WorkflowExecutionStatus,
        close_time_utc: datetime,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).update_execution_status(
                workflow_id=workflow_id,
                status=status,
                close_time_utc=close_time_utc,
                synced_at_utc=synced_at_utc,
            ),
        )

    async def sync_schedules_snapshot(
        self,
        schedules: Sequence[WorkflowScheduleSummary],
        *,
        synced_at_utc: datetime,
        mode: ScheduleSnapshotMode = ScheduleSnapshotMode.REPLACE_ALL,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).sync_schedules_snapshot(
                schedules, synced_at_utc=synced_at_utc, mode=mode
            ),
        )

    async def upsert_schedule_summary(
        self,
        schedule: WorkflowScheduleSummary,
        *,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).upsert_schedule_summary(
                schedule, synced_at_utc=synced_at_utc
            ),
        )

    async def set_schedule_paused(
        self,
        *,
        schedule_id: str,
        paused: bool,
        notes: str | None,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).set_schedule_paused(
                schedule_id=schedule_id,
                paused=paused,
                notes=notes,
                synced_at_utc=synced_at_utc,
            ),
        )

    async def delete_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).delete_schedule(schedule_id=schedule_id),
        )

    async def try_acquire_leader_lease(
        self,
        *,
        namespace: str,
        leader_id: str,
        now_utc: datetime,
        lease_seconds: float,
    ) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).try_acquire_leader_lease(
                namespace=namespace,
                leader_id=leader_id,
                now_utc=now_utc,
                lease_seconds=lease_seconds,
            ),
        )

    async def get_visibility_cursor(
        self,
        *,
        namespace: str,
    ) -> Result[datetime | None, DomainError]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).get_visibility_cursor(
                namespace=namespace
            ),
        )

    async def advance_visibility_cursor(
        self,
        *,
        namespace: str,
        leader_id: str,
        cursor_utc: datetime,
        updated_at_utc: datetime,
    ) -> Result[None, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWorkflowIndexRepository(s).advance_visibility_cursor(
                namespace=namespace,
                leader_id=leader_id,
                cursor_utc=cursor_utc,
                updated_at_utc=updated_at_utc,
            ),
        )


__all__ = ["DatabaseProviderWorkflowIndexRepository"]
