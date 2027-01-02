"""Low-level PostgreSQL 16 SQL statement builders for ``SqlAlchemyWorkflowIndexRepository``."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import delete, desc, literal, select, union_all, update
from sqlalchemy.dialects.postgresql import distinct_on
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from temporal.index._mappers import (
    deduplicate_sorted_executions,
    deduplicate_sorted_schedules,
    escape_like_prefix,
    execution_record_to_summary,
    parse_execution_status,
)
from temporal.index.models import (
    WorkflowExecutionIndexRecord,
    WorkflowScheduleIndexRecord,
)
from temporal.index.ports import CatalogLatestLookupSpec, ScheduleSnapshotMode
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)


async def query_latest_executions(
    session: AsyncSession,
    specs: Sequence[CatalogLatestLookupSpec],
) -> dict[str, WorkflowExecutionSummary]:
    """Resolve batch catalog latest executions in at most two indexed PostgreSQL queries."""
    type_only = [spec for spec in specs if not spec.workflow_id_prefix]
    prefixed = [spec for spec in specs if spec.workflow_id_prefix]
    found: dict[str, WorkflowExecutionSummary] = {}

    if type_only:
        unique_types = sorted({spec.workflow_type for spec in type_only})
        stmt = (
            select(WorkflowExecutionIndexRecord)
            .ext(distinct_on(WorkflowExecutionIndexRecord.workflow_type))
            .where(WorkflowExecutionIndexRecord.workflow_type.in_(unique_types))
            .order_by(
                WorkflowExecutionIndexRecord.workflow_type.asc(),
                desc(WorkflowExecutionIndexRecord.start_time_utc).nulls_last(),
                desc(WorkflowExecutionIndexRecord.workflow_id),
            )
        )
        rows = (await session.execute(stmt)).scalars().all()
        by_type = {row.workflow_type: execution_record_to_summary(row) for row in rows}
        for spec in type_only:
            matched = by_type.get(spec.workflow_type)
            if matched is not None:
                found[spec.key] = matched

    if prefixed:
        tbl = WorkflowExecutionIndexRecord
        branches = [
            select(
                literal(spec.key).label("lookup_key"),
                tbl.workflow_id,
                tbl.run_id,
                tbl.workflow_type,
                tbl.status,
                tbl.task_queue,
                tbl.start_time_utc,
                tbl.close_time_utc,
                tbl.execution_duration_ms,
                tbl.history_length,
            )
            .where(
                tbl.workflow_type == spec.workflow_type,
                tbl.workflow_id.like(
                    escape_like_prefix(spec.workflow_id_prefix or ""),
                    escape="\\",
                ),
            )
            .order_by(
                desc(tbl.start_time_utc).nulls_last(),
                desc(tbl.workflow_id),
            )
            .limit(1)
            .subquery()
            .select()
            for spec in prefixed
        ]
        combined = union_all(*branches) if len(branches) > 1 else branches[0]
        for row in (await session.execute(combined)).all():
            found[str(row.lookup_key)] = WorkflowExecutionSummary(
                workflow_id=str(row.workflow_id),
                run_id=str(row.run_id),
                workflow_type=str(row.workflow_type),
                status=parse_execution_status(str(row.status)),
                task_queue=str(row.task_queue),
                start_time_utc=row.start_time_utc,
                close_time_utc=row.close_time_utc,
                execution_duration_ms=(
                    int(row.execution_duration_ms)
                    if row.execution_duration_ms is not None
                    else None
                ),
                history_length=int(row.history_length or 0),
            )
    return found


async def upsert_execution_rows(
    session: AsyncSession,
    executions: Sequence[WorkflowExecutionSummary],
    *,
    synced_at_utc: datetime,
) -> int:
    """Deterministically sort and bulk-upsert execution summary rows."""
    unique_items = deduplicate_sorted_executions(executions)
    if not unique_items:
        return 0
    ts = synced_at_utc.astimezone(UTC)
    rows = [
        {
            "workflow_id": item.workflow_id.strip(),
            "run_id": item.run_id,
            "workflow_type": item.workflow_type,
            "status": item.status.value,
            "task_queue": item.task_queue,
            "start_time_utc": item.start_time_utc,
            "close_time_utc": item.close_time_utc,
            "execution_duration_ms": item.execution_duration_ms,
            "history_length": item.history_length,
            "synced_at_utc": ts,
        }
        for item in unique_items
    ]
    stmt = pg_insert(WorkflowExecutionIndexRecord).values(rows)
    upsert_stmt = stmt.on_conflict_do_update(
        index_elements=["workflow_id"],
        set_={
            "run_id": stmt.excluded.run_id,
            "workflow_type": stmt.excluded.workflow_type,
            "status": stmt.excluded.status,
            "task_queue": stmt.excluded.task_queue,
            "start_time_utc": stmt.excluded.start_time_utc,
            "close_time_utc": stmt.excluded.close_time_utc,
            "execution_duration_ms": stmt.excluded.execution_duration_ms,
            "history_length": stmt.excluded.history_length,
            "synced_at_utc": stmt.excluded.synced_at_utc,
        },
    )
    await session.execute(upsert_stmt)
    await session.flush()
    return len(rows)


async def insert_execution_if_absent_row(
    session: AsyncSession,
    execution: WorkflowExecutionSummary,
    *,
    synced_at_utc: datetime,
) -> bool:
    """Insert an optimistic start row ONLY if ``workflow_id`` is absent (never clobbers syncer)."""
    clean_id = execution.workflow_id.strip()
    if not clean_id:
        return False
    stmt = (
        pg_insert(WorkflowExecutionIndexRecord)
        .values(
            workflow_id=clean_id,
            run_id=execution.run_id,
            workflow_type=execution.workflow_type,
            status=execution.status.value,
            task_queue=execution.task_queue,
            start_time_utc=execution.start_time_utc,
            close_time_utc=execution.close_time_utc,
            execution_duration_ms=execution.execution_duration_ms,
            history_length=execution.history_length,
            synced_at_utc=synced_at_utc.astimezone(UTC),
        )
        .on_conflict_do_nothing(index_elements=["workflow_id"])
        .returning(WorkflowExecutionIndexRecord.workflow_id)
    )
    inserted = (await session.execute(stmt)).scalar_one_or_none()
    await session.flush()
    return inserted is not None


async def update_execution_status_row(
    session: AsyncSession,
    *,
    workflow_id: str,
    status: WorkflowExecutionStatus,
    close_time_utc: datetime,
    synced_at_utc: datetime,
) -> None:
    """Update only terminal status & close timestamp without clobbering workflow metadata."""
    stmt = (
        update(WorkflowExecutionIndexRecord)
        .where(WorkflowExecutionIndexRecord.workflow_id == workflow_id)
        .values(
            status=status.value,
            close_time_utc=close_time_utc.astimezone(UTC),
            synced_at_utc=synced_at_utc.astimezone(UTC),
        )
    )
    await session.execute(stmt)
    await session.flush()


async def sync_schedule_rows(
    session: AsyncSession,
    schedules: Sequence[WorkflowScheduleSummary],
    *,
    synced_at_utc: datetime,
    mode: ScheduleSnapshotMode = ScheduleSnapshotMode.REPLACE_ALL,
) -> int:
    """Upsert active schedules and prune deleted rows when ``mode`` is ``REPLACE_ALL``."""
    unique_items = deduplicate_sorted_schedules(schedules)
    ts = synced_at_utc.astimezone(UTC)
    prune_missing = mode is ScheduleSnapshotMode.REPLACE_ALL
    if unique_items:
        rows = [
            {
                "schedule_id": item.schedule_id.strip(),
                "workflow_type": item.workflow_type,
                "paused": item.paused,
                "notes": item.notes,
                "cadence_label": item.cadence_label,
                "next_action_utc": item.next_action_utc,
                "recent_action_count": item.recent_action_count,
                "synced_at_utc": ts,
            }
            for item in unique_items
        ]
        stmt = pg_insert(WorkflowScheduleIndexRecord).values(rows)
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=["schedule_id"],
            set_={
                "workflow_type": stmt.excluded.workflow_type,
                "paused": stmt.excluded.paused,
                "notes": stmt.excluded.notes,
                "cadence_label": stmt.excluded.cadence_label,
                "next_action_utc": stmt.excluded.next_action_utc,
                "recent_action_count": stmt.excluded.recent_action_count,
                "synced_at_utc": stmt.excluded.synced_at_utc,
            },
        )
        await session.execute(upsert_stmt)
        if prune_missing:
            active_ids = [item.schedule_id.strip() for item in unique_items]
            await session.execute(
                delete(WorkflowScheduleIndexRecord).where(
                    WorkflowScheduleIndexRecord.schedule_id.not_in(active_ids)
                )
            )
    elif prune_missing:
        await session.execute(delete(WorkflowScheduleIndexRecord))
    await session.flush()
    return len(unique_items)


async def upsert_schedule_row(
    session: AsyncSession,
    schedule: WorkflowScheduleSummary,
    *,
    synced_at_utc: datetime,
) -> None:
    """Upsert a single schedule summary row for optimistic API write-through."""
    stmt = pg_insert(WorkflowScheduleIndexRecord).values(
        schedule_id=schedule.schedule_id.strip(),
        workflow_type=schedule.workflow_type,
        paused=schedule.paused,
        notes=schedule.notes,
        cadence_label=schedule.cadence_label,
        next_action_utc=schedule.next_action_utc,
        recent_action_count=schedule.recent_action_count,
        synced_at_utc=synced_at_utc.astimezone(UTC),
    )
    upsert_stmt = stmt.on_conflict_do_update(
        index_elements=["schedule_id"],
        set_={
            "workflow_type": stmt.excluded.workflow_type,
            "paused": stmt.excluded.paused,
            "notes": stmt.excluded.notes,
            "cadence_label": stmt.excluded.cadence_label,
            "next_action_utc": stmt.excluded.next_action_utc,
            "recent_action_count": stmt.excluded.recent_action_count,
            "synced_at_utc": stmt.excluded.synced_at_utc,
        },
    )
    await session.execute(upsert_stmt)
    await session.flush()


__all__ = [
    "insert_execution_if_absent_row",
    "query_latest_executions",
    "sync_schedule_rows",
    "update_execution_status_row",
    "upsert_execution_rows",
    "upsert_schedule_row",
]
