"""Zero-N+1 bulk async callback binding and late-callback recording for ``platform_workflow_links``."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import Text, bindparam, or_, select, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from correlation._links_mapping import workflow_link_row_dict, workflow_link_to_domain
from correlation.links_domain import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from correlation.links_models import WorkflowLinkRecord

_BIND_CHUNK_SIZE = 1000
_NON_PRIMARY_KINDS = (
    WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED.value,
    WorkflowLinkKind.REPLAY.value,
)


async def bind_children_by_correlation_keys_in_session(
    session: AsyncSession,
    *,
    module_name: str,
    requests: Sequence[WorkflowLinkBatchBindRequest],
    now_utc: datetime,
) -> tuple[WorkflowLinkBindOutcome, ...]:
    """Atomically bind a batch of WAITING links in 1 bulk UPDATE + 1 fallback SELECT (zero N+1)."""
    if not requests:
        return ()

    clean_mod = module_name.strip().lower()
    # Deduplicate first-seen correlation_key within the same batch; duplicates classify below
    first_by_key: dict[str, tuple[int, WorkflowLinkBatchBindRequest]] = {}
    in_batch_dupes: set[int] = set()
    for idx, req in enumerate(requests):
        key = req.correlation_key.strip()
        if not key or not req.child_workflow_id.strip():
            continue
        if key in first_by_key:
            in_batch_dupes.add(idx)
        else:
            first_by_key[key] = (idx, req)

    bound_by_key: dict[str, WorkflowLink] = {}
    update_sql = text(
        "UPDATE platform_workflow_links AS p "
        "SET status = :running_status, "
        "    child_workflow_id = v.child_wf_id, "
        "    child_workflow_type = COALESCE(NULLIF(v.child_wf_type, ''), p.child_workflow_type), "
        "    child_trace_id = COALESCE(NULLIF(v.child_trace_id, ''), p.child_trace_id), "
        "    linked_at_utc = :now_utc, "
        "    updated_at_utc = :now_utc "
        "FROM unnest(:corr_keys, :child_wf_ids, :child_wf_types, :child_trace_ids, :conn_ids, :vendors) "
        "  AS v(corr_key, child_wf_id, child_wf_type, child_trace_id, conn_id, vendor) "
        "WHERE p.module_name = :module_name "
        "  AND (p.correlation_key = v.corr_key OR p.secondary_key = v.corr_key) "
        "  AND p.link_kind NOT IN ('LATE_RESPONSE_SUPPRESSED', 'REPLAY') "
        "  AND p.status = :waiting_status "
        "  AND (p.expires_at_utc IS NULL OR p.expires_at_utc > :now_utc) "
        "  AND (v.conn_id = '' OR p.connection_id = v.conn_id) "
        "  AND (v.vendor = '' OR p.vendor = v.vendor) "
        "RETURNING p.id"
    ).bindparams(
        bindparam("corr_keys", type_=ARRAY(Text)),
        bindparam("child_wf_ids", type_=ARRAY(Text)),
        bindparam("child_wf_types", type_=ARRAY(Text)),
        bindparam("child_trace_ids", type_=ARRAY(Text)),
        bindparam("conn_ids", type_=ARRAY(Text)),
        bindparam("vendors", type_=ARRAY(Text)),
    )

    unique_items = list(first_by_key.items())
    bound_ids: list[str] = []
    for start in range(0, len(unique_items), _BIND_CHUNK_SIZE):
        chunk = unique_items[start : start + _BIND_CHUNK_SIZE]
        res = await session.execute(
            update_sql,
            {
                "running_status": WorkflowLinkStatus.RUNNING.value,
                "waiting_status": WorkflowLinkStatus.WAITING.value,
                "module_name": clean_mod,
                "now_utc": now_utc,
                "corr_keys": [k for k, _ in chunk],
                "child_wf_ids": [r.child_workflow_id.strip() for _, (_, r) in chunk],
                "child_wf_types": [(r.child_workflow_type or "").strip() for _, (_, r) in chunk],
                "child_trace_ids": [(r.child_trace_id or "").strip() for _, (_, r) in chunk],
                "conn_ids": [(r.connection_id or "").strip() for _, (_, r) in chunk],
                "vendors": [(r.vendor or "").strip().lower() for _, (_, r) in chunk],
            },
        )
        bound_ids.extend(res.scalars().all())

    if bound_ids:
        bound_rows = (
            (
                await session.execute(
                    select(WorkflowLinkRecord).where(WorkflowLinkRecord.id.in_(bound_ids))
                )
            )
            .scalars()
            .all()
        )
        for rec in bound_rows:
            dom = workflow_link_to_domain(rec)
            bound_by_key[dom.correlation_key] = dom
            if dom.secondary_key:
                bound_by_key[dom.secondary_key] = dom

    missing_keys = [k for k in first_by_key if k not in bound_by_key]
    existing_by_key: dict[str, WorkflowLink] = {}
    for start in range(0, len(missing_keys), _BIND_CHUNK_SIZE):
        key_chunk = missing_keys[start : start + _BIND_CHUNK_SIZE]
        rows = (
            (
                await session.execute(
                    select(WorkflowLinkRecord).where(
                        WorkflowLinkRecord.module_name == clean_mod,
                        or_(
                            WorkflowLinkRecord.correlation_key.in_(key_chunk),
                            WorkflowLinkRecord.secondary_key.in_(key_chunk),
                        ),
                        WorkflowLinkRecord.link_kind.not_in(_NON_PRIMARY_KINDS),
                    )
                )
            )
            .scalars()
            .all()
        )
        for rec in rows:
            dom = workflow_link_to_domain(rec)
            existing_by_key[dom.correlation_key] = dom
            if dom.secondary_key:
                existing_by_key[dom.secondary_key] = dom

    outcomes: list[WorkflowLinkBindOutcome] = []
    for idx, req in enumerate(requests):
        key = req.correlation_key.strip()
        child_id = req.child_workflow_id.strip()
        if not key or not child_id:
            outcomes.append(WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))
            continue
        if idx in in_batch_dupes:
            parent_ref = bound_by_key.get(key) or existing_by_key.get(key)
            outcomes.append(
                WorkflowLinkBindOutcome(
                    status=(
                        WorkflowLinkBindStatus.DUPLICATE_RESPONSE
                        if parent_ref is not None
                        else WorkflowLinkBindStatus.NOT_FOUND
                    ),
                    link=parent_ref,
                )
            )
            continue
        bound = bound_by_key.get(key)
        if bound is not None:
            outcomes.append(
                WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.BOUND, link=bound)
            )
            continue
        existing = existing_by_key.get(key)
        if existing is None or not existing.matches_scope(
            connection_id=req.connection_id, vendor=req.vendor
        ):
            outcomes.append(WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))
            continue
        if existing.status is WorkflowLinkStatus.RUNNING and existing.child_workflow_id == child_id:
            outcomes.append(
                WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.RESUMED_SELF, link=existing)
            )
            continue
        if existing.status in (WorkflowLinkStatus.EXPIRED, WorkflowLinkStatus.CANCELLED) or (
            existing.status is WorkflowLinkStatus.WAITING
            and existing.expires_at_utc is not None
            and existing.expires_at_utc <= now_utc
        ):
            outcomes.append(
                WorkflowLinkBindOutcome(
                    status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=existing
                )
            )
            continue
        outcomes.append(
            WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.DUPLICATE_RESPONSE, link=existing)
        )
    return tuple(outcomes)


async def _insert_derived_links_batch_in_session(
    session: AsyncSession,
    *,
    entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
    link_kind: WorkflowLinkKind,
    now_utc: datetime,
) -> int:
    if not entries:
        return 0
    links = [
        WorkflowLink.create(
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
        for parent_link, child_workflow_id, child_workflow_type, child_trace_id, status in entries
    ]
    inserted = 0
    for start in range(0, len(links), _BIND_CHUNK_SIZE):
        chunk = links[start : start + _BIND_CHUNK_SIZE]
        stmt = (
            pg_insert(WorkflowLinkRecord)
            .values([workflow_link_row_dict(item) for item in chunk])
            .returning(WorkflowLinkRecord.id)
        )
        inserted += len((await session.execute(stmt)).scalars().all())
    return inserted


async def record_late_response_links_batch_in_session(
    session: AsyncSession,
    *,
    entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
    now_utc: datetime,
) -> int:
    """Bulk-insert LATE_RESPONSE_SUPPRESSED link rows in one statement."""
    return await _insert_derived_links_batch_in_session(
        session,
        entries=[
            (p, cid, ctype, ctrace, WorkflowLinkStatus.LATE_SUPPRESSED)
            for p, cid, ctype, ctrace in entries
        ],
        link_kind=WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED,
        now_utc=now_utc,
    )


async def record_replay_links_batch_in_session(
    session: AsyncSession,
    *,
    entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
    now_utc: datetime,
) -> int:
    """Bulk-insert REPLAY link rows in one statement (zero N+1)."""
    return await _insert_derived_links_batch_in_session(
        session,
        entries=entries,
        link_kind=WorkflowLinkKind.REPLAY,
        now_utc=now_utc,
    )


async def register_links_in_session(
    session: AsyncSession,
    links: Sequence[WorkflowLink],
) -> int:
    """Bulk-insert workflow links idempotently in chunks."""
    inserted = 0
    for idx in range(0, len(links), _BIND_CHUNK_SIZE):
        chunk = links[idx : idx + _BIND_CHUNK_SIZE]
        stmt = (
            pg_insert(WorkflowLinkRecord)
            .values([workflow_link_row_dict(item) for item in chunk])
            .on_conflict_do_nothing()
            .returning(WorkflowLinkRecord.id)
        )
        inserted += len((await session.execute(stmt)).scalars().all())
    return inserted


__all__ = [
    "bind_children_by_correlation_keys_in_session",
    "record_late_response_links_batch_in_session",
    "record_replay_links_batch_in_session",
    "register_links_in_session",
]
