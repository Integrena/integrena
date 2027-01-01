"""Session-scoped PostgreSQL 16 repository for ``temporal.index`` CQRS projections."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import delete, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from security import scrub_string_value
from seedwork import DomainError, Result, TransientError
from temporal.index._execution_reads import fetch_execution_by_id, fetch_executions_page
from temporal.index._mappers import execution_record_to_summary, schedule_record_to_summary
from temporal.index._queries import (
    insert_execution_if_absent_row,
    query_latest_executions,
    sync_schedule_rows,
    update_execution_status_row,
    upsert_execution_rows,
    upsert_schedule_row,
)
from temporal.index.models import (
    WorkflowIndexCheckpointRecord,
    WorkflowScheduleIndexRecord,
)
from temporal.index.ports import (
    DEFAULT_TEMPORAL_NAMESPACE,
    WORKFLOW_INDEX_LEASE_ERROR_CODE,
    WORKFLOW_INDEX_UNAVAILABLE_CODE,
    WORKFLOW_INDEX_WRITE_ERROR_CODE,
    CatalogLatestLookupSpec,
    ScheduleSnapshotMode,
    WorkflowIndexReadPort,
    WorkflowIndexWritePort,
)
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

logger = structlog.get_logger(__name__)


def _db_fail[T](code: str, message: str, table: str) -> Result[T, DomainError]:
    return Result.fail(
        TransientError(
            code=code,
            message=scrub_string_value(message),
            remediation_hint=f"Verify PostgreSQL availability and {table} schema.",
        )
    )


def _norm_namespace(namespace: str) -> str:
    return namespace.strip() or DEFAULT_TEMPORAL_NAMESPACE


class SqlAlchemyWorkflowIndexRepository(WorkflowIndexReadPort, WorkflowIndexWritePort):
    """Session-scoped PostgreSQL 16 repository for workflow & schedule CQRS read projections."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_latest_executions_for_catalog(
        self, specs: Sequence[CatalogLatestLookupSpec]
    ) -> Result[dict[str, WorkflowExecutionSummary], DomainError]:
        if not specs:
            return Result.ok({})
        try:
            return Result.ok(await query_latest_executions(self._session, specs))
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_catalog_query_failed", spec_count=len(specs))
            return _db_fail(
                WORKFLOW_INDEX_UNAVAILABLE_CODE,
                f"Unable to read workflow execution index: {exc}",
                "workflow_executions_index",
            )

    async def get_execution_by_id(
        self, workflow_id: str
    ) -> Result[WorkflowExecutionSummary | None, DomainError]:
        clean = workflow_id.strip()
        if not clean:
            return Result.ok(None)
        try:
            return Result.ok(await fetch_execution_by_id(self._session, clean))
        except SQLAlchemyError as exc:
            return _db_fail(
                WORKFLOW_INDEX_UNAVAILABLE_CODE,
                f"Unable to read workflow execution '{clean}': {exc}",
                "workflow_executions_index",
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
        try:
            return Result.ok(
                await fetch_executions_page(
                    self._session,
                    workflow_type=workflow_type,
                    match_filters=match_filters,
                    status=status,
                    task_queue=task_queue,
                    workflow_id_prefix=workflow_id_prefix,
                    limit=limit,
                    offset=offset,
                )
            )
        except SQLAlchemyError as exc:
            return _db_fail(
                WORKFLOW_INDEX_UNAVAILABLE_CODE,
                f"Unable to list workflow executions: {exc}",
                "workflow_executions_index",
            )

    async def list_schedules(
        self, *, limit: int = 500
    ) -> Result[tuple[WorkflowScheduleSummary, ...], DomainError]:
        safe_limit = max(1, min(limit, 1000))
        try:
            stmt = (
                select(WorkflowScheduleIndexRecord)
                .order_by(WorkflowScheduleIndexRecord.schedule_id.asc())
                .limit(safe_limit)
            )
            rows = (await self._session.execute(stmt)).scalars().all()
            return Result.ok(tuple(schedule_record_to_summary(row) for row in rows))
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_list_schedules_failed")
            return _db_fail(
                WORKFLOW_INDEX_UNAVAILABLE_CODE,
                f"Unable to read workflow schedule index: {exc}",
                "workflow_schedules_index",
            )

    async def get_catalog_snapshot(
        self, specs: Sequence[CatalogLatestLookupSpec], *, schedule_limit: int = 500
    ) -> Result[
        tuple[tuple[WorkflowScheduleSummary, ...], dict[str, WorkflowExecutionSummary]], DomainError
    ]:
        sched_res = await self.list_schedules(limit=schedule_limit)
        if sched_res.is_err:
            return Result.fail(sched_res.unwrap_err())
        latest_res = await self.get_latest_executions_for_catalog(specs)
        if latest_res.is_err:
            return Result.fail(latest_res.unwrap_err())
        return Result.ok((sched_res.unwrap(), latest_res.unwrap()))

    async def upsert_executions(
        self, executions: Sequence[WorkflowExecutionSummary], *, synced_at_utc: datetime
    ) -> Result[int, DomainError]:
        try:
            return Result.ok(
                await upsert_execution_rows(self._session, executions, synced_at_utc=synced_at_utc)
            )
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_upsert_executions_failed", row_count=len(executions))
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to upsert workflow execution index rows: {exc}",
                "workflow_executions_index",
            )

    async def insert_execution_if_absent(
        self, execution: WorkflowExecutionSummary, *, synced_at_utc: datetime
    ) -> Result[bool, DomainError]:
        if not execution.workflow_id.strip():
            return Result.ok(False)
        try:
            return Result.ok(
                await insert_execution_if_absent_row(
                    self._session, execution, synced_at_utc=synced_at_utc
                )
            )
        except SQLAlchemyError as exc:
            logger.exception(
                "workflow_index_insert_execution_failed", workflow_id=execution.workflow_id
            )
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to insert optimistic execution row: {exc}",
                "workflow_executions_index",
            )

    async def update_execution_status(
        self,
        *,
        workflow_id: str,
        status: WorkflowExecutionStatus,
        close_time_utc: datetime,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]:
        clean_id = workflow_id.strip()
        if not clean_id:
            return Result.ok(None)
        try:
            await update_execution_status_row(
                self._session,
                workflow_id=clean_id,
                status=status,
                close_time_utc=close_time_utc,
                synced_at_utc=synced_at_utc,
            )
            return Result.ok(None)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_update_status_failed", workflow_id=clean_id)
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to update workflow status for '{clean_id}': {exc}",
                "workflow_executions_index",
            )

    async def sync_schedules_snapshot(
        self,
        schedules: Sequence[WorkflowScheduleSummary],
        *,
        synced_at_utc: datetime,
        mode: ScheduleSnapshotMode = ScheduleSnapshotMode.REPLACE_ALL,
    ) -> Result[int, DomainError]:
        try:
            count = await sync_schedule_rows(
                self._session,
                schedules,
                synced_at_utc=synced_at_utc,
                mode=mode,
            )
            return Result.ok(count)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_sync_schedules_failed", row_count=len(schedules))
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to sync workflow schedule index snapshot: {exc}",
                "workflow_schedules_index",
            )

    async def upsert_schedule_summary(
        self, schedule: WorkflowScheduleSummary, *, synced_at_utc: datetime
    ) -> Result[None, DomainError]:
        clean_id = schedule.schedule_id.strip()
        if not clean_id:
            return Result.ok(None)
        try:
            await upsert_schedule_row(self._session, schedule, synced_at_utc=synced_at_utc)
            return Result.ok(None)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_upsert_schedule_failed", schedule_id=clean_id)
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to upsert workflow schedule '{clean_id}': {exc}",
                "workflow_schedules_index",
            )

    async def set_schedule_paused(
        self, *, schedule_id: str, paused: bool, notes: str | None, synced_at_utc: datetime
    ) -> Result[None, DomainError]:
        clean_id = schedule_id.strip()
        if not clean_id:
            return Result.ok(None)
        try:
            stmt = (
                update(WorkflowScheduleIndexRecord)
                .where(WorkflowScheduleIndexRecord.schedule_id == clean_id)
                .values(paused=paused, notes=notes, synced_at_utc=synced_at_utc.astimezone(UTC))
            )
            await self._session.execute(stmt)
            await self._session.flush()
            return Result.ok(None)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_set_schedule_paused_failed", schedule_id=clean_id)
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to update schedule paused state: {exc}",
                "workflow_schedules_index",
            )

    async def delete_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        clean_id = schedule_id.strip()
        if not clean_id:
            return Result.ok(None)
        try:
            await self._session.execute(
                delete(WorkflowScheduleIndexRecord).where(
                    WorkflowScheduleIndexRecord.schedule_id == clean_id
                )
            )
            await self._session.flush()
            return Result.ok(None)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_delete_schedule_failed", schedule_id=clean_id)
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to delete workflow schedule '{clean_id}': {exc}",
                "workflow_schedules_index",
            )

    async def try_acquire_leader_lease(
        self, *, namespace: str, leader_id: str, now_utc: datetime, lease_seconds: float
    ) -> Result[bool, DomainError]:
        clean_ns = _norm_namespace(namespace)
        now = now_utc.astimezone(UTC)
        lease_until = now + timedelta(seconds=max(1.0, lease_seconds))
        tbl = WorkflowIndexCheckpointRecord
        try:
            stmt = pg_insert(tbl).values(
                namespace=clean_ns,
                leader_id=leader_id,
                lease_expires_at_utc=lease_until,
                last_visibility_cursor_utc=None,
                updated_at_utc=now,
            )
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=["namespace"],
                set_={
                    "leader_id": stmt.excluded.leader_id,
                    "lease_expires_at_utc": stmt.excluded.lease_expires_at_utc,
                    "updated_at_utc": stmt.excluded.updated_at_utc,
                },
                where=or_(tbl.lease_expires_at_utc <= now, tbl.leader_id == leader_id),
            ).returning(tbl.namespace)
            won = (await self._session.execute(upsert_stmt)).scalar_one_or_none()
            await self._session.flush()
            return Result.ok(won is not None)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_leader_lease_failed", namespace=clean_ns)
            return _db_fail(
                WORKFLOW_INDEX_LEASE_ERROR_CODE,
                f"Failed to acquire workflow index sync lease: {exc}",
                "workflow_index_checkpoints",
            )

    async def get_visibility_cursor(
        self, *, namespace: str
    ) -> Result[datetime | None, DomainError]:
        clean_ns = _norm_namespace(namespace)
        try:
            stmt = select(WorkflowIndexCheckpointRecord.last_visibility_cursor_utc).where(
                WorkflowIndexCheckpointRecord.namespace == clean_ns
            )
            return Result.ok((await self._session.execute(stmt)).scalar_one_or_none())
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_get_cursor_failed", namespace=clean_ns)
            return _db_fail(
                WORKFLOW_INDEX_UNAVAILABLE_CODE,
                f"Failed to read workflow index cursor: {exc}",
                "workflow_index_checkpoints",
            )

    async def advance_visibility_cursor(
        self, *, namespace: str, leader_id: str, cursor_utc: datetime, updated_at_utc: datetime
    ) -> Result[None, DomainError]:
        clean_ns = _norm_namespace(namespace)
        try:
            stmt = (
                update(WorkflowIndexCheckpointRecord)
                .where(
                    WorkflowIndexCheckpointRecord.namespace == clean_ns,
                    WorkflowIndexCheckpointRecord.leader_id == leader_id,
                )
                .values(
                    last_visibility_cursor_utc=cursor_utc.astimezone(UTC),
                    updated_at_utc=updated_at_utc.astimezone(UTC),
                )
            )
            await self._session.execute(stmt)
            await self._session.flush()
            return Result.ok(None)
        except SQLAlchemyError as exc:
            logger.exception("workflow_index_advance_cursor_failed", namespace=clean_ns)
            return _db_fail(
                WORKFLOW_INDEX_WRITE_ERROR_CODE,
                f"Failed to advance workflow index cursor: {exc}",
                "workflow_index_checkpoints",
            )


__all__ = [
    "SqlAlchemyWorkflowIndexRepository",
    "execution_record_to_summary",
    "schedule_record_to_summary",
]
