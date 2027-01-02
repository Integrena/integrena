"""Connected workflow run-to-run link tree endpoint."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel

from api.application.workflows import GetWorkflowLinksQuery, GetWorkflowLinksUseCase
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.runtime import get_api_runtime
from authz import PlatformCapability
from correlation import WorkflowLinkErrorCode, WorkflowLinkStatus
from http_api import (
    RequireCapability,
    WorkflowLinkNodeResponse,
    raise_http_for_domain_error,
    serialize_workflow_link,
)
from seedwork import TransientError

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


class WorkflowLinkStatusCountsResponse(BaseModel):
    waiting: int = 0
    running: int = 0
    completed: int = 0
    failed: int = 0
    expired: int = 0
    cancelled: int = 0
    late_suppressed: int = 0
    total: int = 0


class WorkflowRunLinksResponse(BaseModel):
    workflow_id: str
    parent_link: WorkflowLinkNodeResponse | None = None
    counts: WorkflowLinkStatusCountsResponse
    items: list[WorkflowLinkNodeResponse]
    next_cursor: str | None = None


@router.get("/{workflow_id:path}/links", response_model=WorkflowRunLinksResponse)
async def get_workflow_links(
    workflow_id: str,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="workflow",
                resource_id_param="workflow_id",
            )
        ),
    ],
    status: WorkflowLinkStatus | None = None,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, max_length=512),
) -> WorkflowRunLinksResponse:
    runtime = get_api_runtime(request)
    if runtime.workflow_link_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                message="Workflow links repository is not configured on this API instance.",
                remediation_hint="Verify workflow_link_repo wiring in ApiRuntime.",
            )
        )
    use_case = GetWorkflowLinksUseCase(workflow_link_repo=runtime.workflow_link_repo)
    res = await use_case.execute(
        GetWorkflowLinksQuery(
            workflow_id=workflow_id,
            status=status,
            limit=limit,
            cursor=cursor,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    tree = res.unwrap()
    catalog = resolve_module_catalog(runtime)
    display_names = {entry.workflow_type: entry.display_name for entry in catalog.workflow_catalog}
    trigger_labels = {
        entry.workflow_type: entry.trigger_kind.label for entry in catalog.workflow_catalog
    }
    return WorkflowRunLinksResponse(
        workflow_id=tree.workflow_id,
        parent_link=(
            serialize_workflow_link(
                tree.parent_link, display_names=display_names, trigger_labels=trigger_labels
            )
            if tree.parent_link is not None
            else None
        ),
        counts=WorkflowLinkStatusCountsResponse(
            waiting=tree.counts.waiting,
            running=tree.counts.running,
            completed=tree.counts.completed,
            failed=tree.counts.failed,
            expired=tree.counts.expired,
            cancelled=tree.counts.cancelled,
            late_suppressed=tree.counts.late_suppressed,
            total=tree.counts.total,
        ),
        items=[
            serialize_workflow_link(
                item, display_names=display_names, trigger_labels=trigger_labels
            )
            for item in tree.items
        ],
        next_cursor=tree.next_cursor,
    )


__all__ = [
    "WorkflowLinkNodeResponse",
    "WorkflowLinkStatusCountsResponse",
    "WorkflowRunLinksResponse",
    "router",
]
