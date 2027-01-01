"""Execution read queries for PostgreSQL ``workflow_executions_index``."""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from temporal.index._mappers import execution_record_to_summary
from temporal.index.models import WorkflowExecutionIndexRecord
from temporal.inspector import WorkflowExecutionStatus, WorkflowExecutionSummary


async def fetch_execution_by_id(
    session: AsyncSession, workflow_id: str
) -> WorkflowExecutionSummary | None:
    """Fetch one indexed workflow execution summary by workflow_id."""
    row = (
        await session.execute(
            select(WorkflowExecutionIndexRecord).where(
                WorkflowExecutionIndexRecord.workflow_id == workflow_id
            )
        )
    ).scalar_one_or_none()
    return execution_record_to_summary(row) if row is not None else None


async def fetch_executions_page(
    session: AsyncSession,
    *,
    workflow_type: str | None = None,
    match_filters: Sequence[tuple[str, str | None]] | None = None,
    status: WorkflowExecutionStatus | None = None,
    task_queue: str | None = None,
    workflow_id_prefix: str | None = None,
    limit: int = 25,
    offset: int = 0,
) -> tuple[WorkflowExecutionSummary, ...]:
    """Query filtered, paginated workflow execution index rows ordered newest-first."""
    stmt = select(WorkflowExecutionIndexRecord)
    if match_filters:
        clauses = []
        for wf_type, wf_prefix in match_filters:
            clean_type = wf_type.strip()
            if not clean_type:
                continue
            cond = WorkflowExecutionIndexRecord.workflow_type == clean_type
            if wf_prefix and wf_prefix.strip():
                cond = and_(
                    cond,
                    WorkflowExecutionIndexRecord.workflow_id.startswith(wf_prefix.strip()),
                )
            clauses.append(cond)
        if not clauses:
            return ()
        stmt = stmt.where(or_(*clauses))
    elif workflow_type and workflow_type.strip():
        stmt = stmt.where(WorkflowExecutionIndexRecord.workflow_type == workflow_type.strip())
    if status is not None:
        stmt = stmt.where(WorkflowExecutionIndexRecord.status == status.value)
    if task_queue and task_queue.strip():
        stmt = stmt.where(WorkflowExecutionIndexRecord.task_queue == task_queue.strip())
    if workflow_id_prefix and workflow_id_prefix.strip():
        stmt = stmt.where(
            WorkflowExecutionIndexRecord.workflow_id.startswith(workflow_id_prefix.strip())
        )
    stmt = (
        stmt.order_by(
            WorkflowExecutionIndexRecord.start_time_utc.desc().nulls_last(),
            WorkflowExecutionIndexRecord.workflow_id.desc(),
        )
        .limit(max(1, min(limit, 100)))
        .offset(max(0, offset))
    )
    rows = (await session.execute(stmt)).scalars().all()
    return tuple(execution_record_to_summary(r) for r in rows)


__all__ = ["fetch_execution_by_id", "fetch_executions_page"]
