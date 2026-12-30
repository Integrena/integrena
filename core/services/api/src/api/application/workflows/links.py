"""Application use case querying connected workflow run link trees."""

from __future__ import annotations

from dataclasses import dataclass

from correlation import (
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
    WorkflowRunLinkTree,
)
from seedwork import DomainError, Result, ValidationError

_MAX_PAGE_LIMIT = 100


@dataclass(frozen=True, slots=True)
class GetWorkflowLinksQuery:
    """Query parameters for loading a workflow run's parent link, status rollup, and child links."""

    workflow_id: str
    status: WorkflowLinkStatus | None = None
    limit: int = 20
    cursor: str | None = None


class GetWorkflowLinksUseCase:
    """Retrieve the paginated run-to-run link tree for any workflow execution."""

    def __init__(self, *, workflow_link_repo: WorkflowLinkRepositoryPort) -> None:
        self._workflow_link_repo = workflow_link_repo

    async def execute(
        self,
        query: GetWorkflowLinksQuery,
    ) -> Result[WorkflowRunLinkTree, DomainError]:
        clean_wf = query.workflow_id.strip()
        if not clean_wf:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORKFLOW_ID",
                    message="workflow_id must be non-blank.",
                    remediation_hint="Provide a valid workflow execution identifier.",
                )
            )
        bounded_limit = max(1, min(query.limit, _MAX_PAGE_LIMIT))
        return await self._workflow_link_repo.get_run_tree(
            workflow_id=clean_wf,
            status_filter=query.status,
            limit=bounded_limit,
            cursor=query.cursor,
        )


__all__ = [
    "GetWorkflowLinksQuery",
    "GetWorkflowLinksUseCase",
]
