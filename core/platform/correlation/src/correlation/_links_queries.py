"""Indexed read-side queries for ``platform_workflow_links`` (run tree, rollups, search)."""

from __future__ import annotations

from collections.abc import Mapping

from sqlalchemy import desc, func, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from correlation._links_mapping import (
    decode_link_cursor,
    encode_link_cursor,
    workflow_link_to_domain,
)
from correlation.links_domain import (
    WorkflowLink,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
    WorkflowRunLinkTree,
)
from correlation.links_models import WorkflowLinkRecord
from seedwork import DomainError, Result

_MAX_TREE_PAGE_SIZE = 100


async def fetch_run_tree(
    session: AsyncSession,
    *,
    workflow_id: str,
    status_filter: WorkflowLinkStatus | None = None,
    limit: int = 20,
    cursor: str | None = None,
) -> Result[WorkflowRunLinkTree, DomainError]:
    """Load parent link, grouped status counts, and keyset-paginated child links in O(log N)."""
    clean_wf = workflow_id.strip()
    capped = max(1, min(limit, _MAX_TREE_PAGE_SIZE))
    decoded_res = decode_link_cursor(cursor)
    if decoded_res.is_err:
        return Result.fail(decoded_res.unwrap_err())
    decoded = decoded_res.unwrap()

    parent_rec = (
        await session.execute(
            select(WorkflowLinkRecord)
            .where(WorkflowLinkRecord.child_workflow_id == clean_wf)
            .order_by(desc(WorkflowLinkRecord.created_at_utc), desc(WorkflowLinkRecord.id))
            .limit(1)
        )
    ).scalar_one_or_none()
    parent_link = workflow_link_to_domain(parent_rec) if parent_rec is not None else None

    count_rows = (
        await session.execute(
            select(WorkflowLinkRecord.status, func.count(WorkflowLinkRecord.id))
            .where(WorkflowLinkRecord.parent_workflow_id == clean_wf)
            .group_by(WorkflowLinkRecord.status)
        )
    ).all()
    by_status = {str(st): int(cnt) for st, cnt in count_rows}
    counts = WorkflowLinkStatusCounts(
        waiting=by_status.get(WorkflowLinkStatus.WAITING.value, 0),
        running=by_status.get(WorkflowLinkStatus.RUNNING.value, 0),
        completed=by_status.get(WorkflowLinkStatus.COMPLETED.value, 0),
        failed=by_status.get(WorkflowLinkStatus.FAILED.value, 0),
        expired=by_status.get(WorkflowLinkStatus.EXPIRED.value, 0),
        cancelled=by_status.get(WorkflowLinkStatus.CANCELLED.value, 0),
        late_suppressed=by_status.get(WorkflowLinkStatus.LATE_SUPPRESSED.value, 0),
    )

    stmt = select(WorkflowLinkRecord).where(WorkflowLinkRecord.parent_workflow_id == clean_wf)
    if status_filter is not None:
        stmt = stmt.where(WorkflowLinkRecord.status == status_filter.value)
    if decoded is not None:
        cur_ts, cur_id = decoded
        stmt = stmt.where(
            tuple_(WorkflowLinkRecord.created_at_utc, WorkflowLinkRecord.id) < (cur_ts, cur_id)
        )
    stmt = stmt.order_by(
        desc(WorkflowLinkRecord.created_at_utc), desc(WorkflowLinkRecord.id)
    ).limit(capped + 1)
    rows = list((await session.execute(stmt)).scalars().all())
    has_more = len(rows) > capped
    page_rows = rows[:capped]
    next_cursor = (
        encode_link_cursor(page_rows[-1].created_at_utc, page_rows[-1].id)
        if has_more and page_rows
        else None
    )
    return Result.ok(
        WorkflowRunLinkTree(
            workflow_id=clean_wf,
            parent_link=parent_link,
            counts=counts,
            items=tuple(workflow_link_to_domain(r) for r in page_rows),
            next_cursor=next_cursor,
        )
    )


async def count_waiting_links_by_parent_type(session: AsyncSession) -> Mapping[str, int]:
    """Return active ``WAITING`` link counts grouped by ``parent_workflow_type``."""
    rows = (
        await session.execute(
            select(WorkflowLinkRecord.parent_workflow_type, func.count(WorkflowLinkRecord.id))
            .where(WorkflowLinkRecord.status == WorkflowLinkStatus.WAITING.value)
            .group_by(WorkflowLinkRecord.parent_workflow_type)
        )
    ).all()
    return {str(wf_type): int(cnt) for wf_type, cnt in rows}


async def search_links_by_correlation(
    session: AsyncSession,
    *,
    query: str,
    limit: int = 25,
) -> tuple[WorkflowLink, ...]:
    """Exact-match indexed search across correlation, trace, item, and workflow identifiers."""
    clean = query.strip()
    if not clean or limit <= 0:
        return ()
    capped = min(limit, _MAX_TREE_PAGE_SIZE)
    stmt = (
        select(WorkflowLinkRecord)
        .where(
            or_(
                WorkflowLinkRecord.correlation_key == clean,
                WorkflowLinkRecord.secondary_key == clean,
                WorkflowLinkRecord.item_label == clean,
                WorkflowLinkRecord.root_trace_id == clean,
                WorkflowLinkRecord.child_trace_id == clean,
                WorkflowLinkRecord.parent_workflow_id == clean,
                WorkflowLinkRecord.child_workflow_id == clean,
            )
        )
        .order_by(desc(WorkflowLinkRecord.created_at_utc), desc(WorkflowLinkRecord.id))
        .limit(capped)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return tuple(workflow_link_to_domain(r) for r in rows)


__all__ = [
    "count_waiting_links_by_parent_type",
    "fetch_run_tree",
    "search_links_by_correlation",
]
