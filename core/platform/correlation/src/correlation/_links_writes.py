"""Write-side SQL helpers for ``platform_workflow_links`` (bind, expiry claim, batch reconcile)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from sqlalchemy import DateTime, Text, and_, bindparam, or_, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession

from correlation._links_mapping import workflow_link_to_domain, workflow_link_to_record
from correlation.links_domain import (
    TERMINAL_WORKFLOW_LINK_STATUSES,
    WorkflowLink,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from correlation.links_models import WorkflowLinkRecord

_MAX_CLAIM_BATCH_SIZE = 1000
_RECONCILE_CHUNK_SIZE = 500


async def bind_child_link_in_session(
    session: AsyncSession,
    *,
    module_name: str,
    correlation_key: str,
    child_workflow_id: str,
    child_workflow_type: str | None,
    child_trace_id: str | None,
    connection_id: str | None,
    vendor: str | None,
    now_utc: datetime,
) -> WorkflowLinkBindOutcome:
    """Atomically claim a ``WAITING`` link row or classify the non-bound outcome."""
    where_clauses = [
        WorkflowLinkRecord.module_name == module_name,
        or_(
            WorkflowLinkRecord.correlation_key == correlation_key,
            WorkflowLinkRecord.secondary_key == correlation_key,
        ),
        WorkflowLinkRecord.link_kind.not_in(
            (WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED.value, WorkflowLinkKind.REPLAY.value)
        ),
        WorkflowLinkRecord.status == WorkflowLinkStatus.WAITING.value,
        or_(
            WorkflowLinkRecord.expires_at_utc.is_(None),
            WorkflowLinkRecord.expires_at_utc > now_utc,
        ),
    ]
    if connection_id is not None:
        where_clauses.append(WorkflowLinkRecord.connection_id == connection_id)
    if vendor is not None:
        where_clauses.append(WorkflowLinkRecord.vendor == vendor)

    values: dict[str, object] = {
        "status": WorkflowLinkStatus.RUNNING.value,
        "child_workflow_id": child_workflow_id,
        "linked_at_utc": now_utc,
        "updated_at_utc": now_utc,
    }
    if child_workflow_type is not None and child_workflow_type.strip():
        values["child_workflow_type"] = child_workflow_type.strip()
    if child_trace_id is not None and child_trace_id.strip():
        values["child_trace_id"] = child_trace_id.strip()

    upd = (
        update(WorkflowLinkRecord)
        .where(and_(*where_clauses))
        .values(**values)
        .returning(WorkflowLinkRecord)
    )
    bound_rec = (await session.execute(upd)).scalar_one_or_none()
    if bound_rec is not None:
        return WorkflowLinkBindOutcome(
            status=WorkflowLinkBindStatus.BOUND,
            link=workflow_link_to_domain(bound_rec),
        )

    existing_stmt = select(WorkflowLinkRecord).where(
        WorkflowLinkRecord.module_name == module_name,
        or_(
            WorkflowLinkRecord.correlation_key == correlation_key,
            WorkflowLinkRecord.secondary_key == correlation_key,
        ),
        WorkflowLinkRecord.link_kind.not_in(
            (WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED.value, WorkflowLinkKind.REPLAY.value)
        ),
    )
    existing_rec = (await session.execute(existing_stmt)).scalar_one_or_none()
    if existing_rec is None:
        return WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND)

    existing = workflow_link_to_domain(existing_rec)
    if not existing.matches_scope(connection_id=connection_id, vendor=vendor):
        return WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND)

    if (
        existing.status is WorkflowLinkStatus.RUNNING
        and existing.child_workflow_id == child_workflow_id
    ):
        return WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.RESUMED_SELF, link=existing)
    if existing.status in (WorkflowLinkStatus.EXPIRED, WorkflowLinkStatus.CANCELLED) or (
        existing.status is WorkflowLinkStatus.WAITING
        and existing.expires_at_utc is not None
        and existing.expires_at_utc <= now_utc
    ):
        return WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=existing)
    return WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.DUPLICATE_RESPONSE, link=existing)


async def claim_expired_links_in_session(
    session: AsyncSession,
    *,
    module_name: str,
    now_utc: datetime,
    limit: int,
) -> tuple[WorkflowLink, ...]:
    """Atomically claim overdue ``WAITING`` rows with ``FOR UPDATE SKIP LOCKED``."""
    capped_limit = min(limit, _MAX_CLAIM_BATCH_SIZE)
    sql = text(
        "WITH due AS ("
        "  SELECT id FROM platform_workflow_links"
        "  WHERE module_name = :module_name"
        "    AND status = :waiting_status"
        "    AND expires_at_utc IS NOT NULL"
        "    AND expires_at_utc <= :now_utc"
        "  ORDER BY expires_at_utc ASC, id ASC"
        "  LIMIT :limit"
        "  FOR UPDATE SKIP LOCKED"
        ") "
        "UPDATE platform_workflow_links AS p "
        "SET status = :expired_status, completed_at_utc = :now_utc, updated_at_utc = :now_utc "
        "FROM due WHERE p.id = due.id "
        "RETURNING p.id"
    )
    ids = tuple(
        (
            await session.execute(
                sql,
                {
                    "module_name": module_name,
                    "waiting_status": WorkflowLinkStatus.WAITING.value,
                    "expired_status": WorkflowLinkStatus.EXPIRED.value,
                    "now_utc": now_utc,
                    "limit": capped_limit,
                },
            )
        )
        .scalars()
        .all()
    )
    if not ids:
        return ()
    rows = (
        (
            await session.execute(
                select(WorkflowLinkRecord)
                .where(WorkflowLinkRecord.id.in_(ids))
                .order_by(WorkflowLinkRecord.expires_at_utc.asc(), WorkflowLinkRecord.id)
            )
        )
        .scalars()
        .all()
    )
    return tuple(workflow_link_to_domain(r) for r in rows)


async def reconcile_terminal_children_in_session(
    session: AsyncSession,
    *,
    child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
    child_workflow_types: Mapping[str, str] | None = None,
    now_utc: datetime,
) -> int:
    """Batch-reconcile terminal child workflows in chunks of 500 via single PostgreSQL unnest."""
    type_map = child_workflow_types or {}
    eligible: list[tuple[str, str, datetime, str]] = []
    for child_wf_id, (status, closed_at) in child_statuses.items():
        clean_id = child_wf_id.strip()
        if not clean_id or status not in TERMINAL_WORKFLOW_LINK_STATUSES:
            continue
        effective_closed = (closed_at or now_utc).astimezone(UTC)
        wf_type = (type_map.get(child_wf_id) or type_map.get(clean_id) or "").strip()
        eligible.append((clean_id, status.value, effective_closed, wf_type))
    if not eligible:
        return 0

    stmt = text(
        "UPDATE platform_workflow_links AS p "
        "SET status = v.target_status, "
        "    child_workflow_type = COALESCE(NULLIF(v.child_wf_type, ''), p.child_workflow_type), "
        "    completed_at_utc = v.closed_at, "
        "    updated_at_utc = :now_utc "
        "FROM unnest(:wf_ids, :statuses, :closed_ats, :child_wf_types) "
        "  AS v(wf_id, target_status, closed_at, child_wf_type) "
        "WHERE p.child_workflow_id = v.wf_id "
        "  AND p.status IN (:waiting_status, :running_status) "
        "RETURNING p.id"
    ).bindparams(
        bindparam("wf_ids", type_=ARRAY(Text)),
        bindparam("statuses", type_=ARRAY(Text)),
        bindparam("closed_ats", type_=ARRAY(DateTime(timezone=True))),
        bindparam("child_wf_types", type_=ARRAY(Text)),
    )
    total_updated = 0
    for idx in range(0, len(eligible), _RECONCILE_CHUNK_SIZE):
        chunk = eligible[idx : idx + _RECONCILE_CHUNK_SIZE]
        res = await session.execute(
            stmt,
            {
                "wf_ids": [item[0] for item in chunk],
                "statuses": [item[1] for item in chunk],
                "closed_ats": [item[2] for item in chunk],
                "child_wf_types": [item[3] for item in chunk],
                "now_utc": now_utc,
                "waiting_status": WorkflowLinkStatus.WAITING.value,
                "running_status": WorkflowLinkStatus.RUNNING.value,
            },
        )
        total_updated += len(res.scalars().all())
    return total_updated


async def insert_derived_child_link_in_session(
    session: AsyncSession,
    *,
    parent_link: WorkflowLink,
    child_workflow_id: str,
    child_workflow_type: str,
    link_kind: WorkflowLinkKind,
    status: WorkflowLinkStatus,
    child_trace_id: str | None,
    now_utc: datetime,
) -> WorkflowLink:
    """Create and persist a derived child link (late callback or surgical replay)."""
    derived = WorkflowLink.create(
        module_name=parent_link.module_name,
        root_workflow_id=parent_link.root_workflow_id,
        parent_workflow_id=parent_link.parent_workflow_id,
        parent_workflow_type=parent_link.parent_workflow_type,
        child_workflow_id=child_workflow_id,
        child_workflow_type=child_workflow_type,
        link_kind=link_kind,
        status=status,
        correlation_key=parent_link.correlation_key,
        secondary_key=parent_link.secondary_key,
        item_label=parent_link.item_label,
        waiting_on_label=parent_link.waiting_on_label,
        root_trace_id=parent_link.root_trace_id,
        child_trace_id=child_trace_id,
        connection_id=parent_link.connection_id,
        vendor=parent_link.vendor,
        expires_at_utc=parent_link.expires_at_utc,
        clock=lambda: now_utc,
    )
    session.add(workflow_link_to_record(derived))
    await session.flush()
    return derived


async def mark_link_terminal_in_session(
    session: AsyncSession,
    *,
    child_workflow_id: str,
    status: WorkflowLinkStatus,
    now_utc: datetime,
) -> int:
    """Transition any open link matching ``child_workflow_id`` to a terminal status."""
    stmt = (
        update(WorkflowLinkRecord)
        .where(
            WorkflowLinkRecord.child_workflow_id == child_workflow_id,
            WorkflowLinkRecord.status.in_(
                (WorkflowLinkStatus.WAITING.value, WorkflowLinkStatus.RUNNING.value)
            ),
        )
        .values(status=status.value, completed_at_utc=now_utc, updated_at_utc=now_utc)
        .returning(WorkflowLinkRecord.id)
    )
    return len((await session.execute(stmt)).scalars().all())


async def cancel_waiting_links_by_parent_in_session(
    session: AsyncSession,
    *,
    parent_workflow_id: str,
    now_utc: datetime,
) -> int:
    """Transition all ``WAITING`` links for ``parent_workflow_id`` to ``CANCELLED``."""
    stmt = (
        update(WorkflowLinkRecord)
        .where(
            WorkflowLinkRecord.parent_workflow_id == parent_workflow_id,
            WorkflowLinkRecord.status == WorkflowLinkStatus.WAITING.value,
        )
        .values(
            status=WorkflowLinkStatus.CANCELLED.value,
            completed_at_utc=now_utc,
            updated_at_utc=now_utc,
        )
        .returning(WorkflowLinkRecord.id)
    )
    return len((await session.execute(stmt)).scalars().all())


__all__ = [
    "bind_child_link_in_session",
    "cancel_waiting_links_by_parent_in_session",
    "claim_expired_links_in_session",
    "insert_derived_child_link_in_session",
    "mark_link_terminal_in_session",
    "reconcile_terminal_children_in_session",
]
