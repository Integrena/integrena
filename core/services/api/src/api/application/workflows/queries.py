"""Co-located CQRS queries for listing Temporal workflows, details, and schedules."""

from __future__ import annotations

from dataclasses import dataclass

from api.ports import WorkflowOperationsPort
from http_api import strip_tenant_workflow_prefix
from seedwork import DomainError, Result
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)

MAX_BOUNDED_SCHEDULE_SCAN_PAGES = 5
BOUNDED_SCHEDULE_SCAN_PAGE_SIZE = 100


@dataclass(frozen=True)
class ListWorkflowsQuery:
    status: WorkflowExecutionStatus | None = None
    workflow_type: str | None = None
    workflow_types: tuple[str, ...] | None = None
    task_queue: str | None = None
    workflow_id_prefix: str | None = None
    page_size: int = 25
    next_page_token: str | None = None


@dataclass(frozen=True)
class GetWorkflowDetailQuery:
    workflow_id: str
    run_id: str | None = None


@dataclass(frozen=True)
class ListSchedulesQuery:
    workflow_type: str | None = None
    schedule_id: str | None = None
    page_size: int = 25
    next_page_token: str | None = None


class ListWorkflowsUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: ListWorkflowsQuery
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await self._workflow_ops.list_workflows(
            status=query.status,
            workflow_type=query.workflow_type,
            workflow_types=query.workflow_types,
            task_queue=query.task_queue,
            workflow_id_prefix=query.workflow_id_prefix,
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )


class GetWorkflowDetailUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: GetWorkflowDetailQuery
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        return await self._workflow_ops.get_workflow_detail(
            workflow_id=query.workflow_id,
            run_id=query.run_id,
        )


async def collect_schedules_bounded(
    workflow_ops: WorkflowOperationsPort,
    *,
    workflow_type: str | None = None,
    schedule_id: str | None = None,
    max_pages: int = MAX_BOUNDED_SCHEDULE_SCAN_PAGES,
    page_size: int = BOUNDED_SCHEDULE_SCAN_PAGE_SIZE,
) -> Result[tuple[WorkflowScheduleSummary, ...], DomainError]:
    """Scan up to ``max_pages`` pages of schedules without silently dropping page 2+ matches."""
    target_type = workflow_type.strip() if workflow_type and workflow_type.strip() else None
    target_id = schedule_id.strip() if schedule_id and schedule_id.strip() else None
    target_id_stripped = strip_tenant_workflow_prefix(target_id) if target_id is not None else None
    collected: list[WorkflowScheduleSummary] = []
    next_token: str | None = None
    for _ in range(max_pages):
        res = await workflow_ops.list_schedules(page_size=page_size, next_page_token=next_token)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        page = res.unwrap()
        for item in page.items:
            if target_type is not None and item.workflow_type != target_type:
                continue
            if (
                target_id is not None
                and item.schedule_id != target_id
                and strip_tenant_workflow_prefix(item.schedule_id) != target_id_stripped
            ):
                continue
            collected.append(item)
        if not page.next_page_token:
            break
        next_token = page.next_page_token
    return Result.ok(tuple(collected))


class ListSchedulesUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(self, query: ListSchedulesQuery) -> Result[WorkflowSchedulePage, DomainError]:
        has_type_filter = bool(query.workflow_type and query.workflow_type.strip())
        has_id_filter = bool(query.schedule_id and query.schedule_id.strip())
        if has_type_filter or has_id_filter:
            bounded_res = await collect_schedules_bounded(
                self._workflow_ops,
                workflow_type=query.workflow_type,
                schedule_id=query.schedule_id,
            )
            if bounded_res.is_err:
                return Result.fail(bounded_res.unwrap_err())
            return Result.ok(
                WorkflowSchedulePage(
                    items=bounded_res.unwrap()[: query.page_size],
                    next_page_token=None,
                )
            )
        return await self._workflow_ops.list_schedules(
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )
