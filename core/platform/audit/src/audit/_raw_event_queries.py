"""Focused SQLAlchemy query and batch-persistence helpers for raw_event_audit."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

from sqlalchemy import ColumnElement, and_, asc, desc, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit.domain import RawEventAudit, RawEventStatus
from audit.models import RawEventAuditRecord
from audit.ports import RawEventSourceScope
from database import (
    validate_inline_jsonb_payloads,
)
from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from seedwork import DomainError, Result, ValidationError


def build_source_scope_predicate(
    scopes: Sequence[RawEventSourceScope],
) -> ColumnElement[bool] | None:
    """Build an OR-ed SQL predicate scoping raw events strictly to (source_system, event_type)."""
    by_source: dict[str, set[str] | None] = {}
    for scope in scopes:
        src = scope.source_system.strip()
        if not src:
            continue
        ev_type = scope.event_type.strip().lower() if scope.event_type else None
        if ev_type is None or ev_type == "*":
            by_source[src] = None
            continue
        existing = by_source.get(src)
        if existing is None and src in by_source:
            continue
        if existing is None:
            by_source[src] = {ev_type}
        else:
            existing.add(ev_type)

    clauses: list[ColumnElement[bool]] = []
    for src, event_types in by_source.items():
        if event_types is None:
            clauses.append(RawEventAuditRecord.source_system == src)
        else:
            clauses.append(
                and_(
                    RawEventAuditRecord.source_system == src,
                    func.lower(RawEventAuditRecord.event_type).in_(sorted(event_types)),
                )
            )
    if not clauses:
        return None
    return clauses[0] if len(clauses) == 1 else or_(*clauses)


async def list_raw_events_by_source_scopes(
    session: AsyncSession,
    scopes: Sequence[RawEventSourceScope],
    *,
    status: RawEventStatus | None = None,
    trace_id_query: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> tuple[list[RawEventAuditRecord], int]:
    """List raw event records scoped by (source_system, event_type) with exact index-backed trace lookup."""
    scope_pred = build_source_scope_predicate(scopes)
    if scope_pred is None:
        return ([], 0)
    predicates: list[ColumnElement[bool]] = [scope_pred]
    if status is not None:
        predicates.append(RawEventAuditRecord.status == status.value)
    clean_q = (trace_id_query or "").strip()
    if clean_q:
        predicates.append(RawEventAuditRecord.trace_id == clean_q)
    safe_limit = max(1, min(limit, 200))
    safe_offset = max(0, offset)
    count_stmt = select(func.count()).select_from(RawEventAuditRecord).where(*predicates)
    total = int((await session.execute(count_stmt)).scalar_one() or 0)
    if total == 0:
        return ([], 0)
    stmt = (
        select(RawEventAuditRecord)
        .where(*predicates)
        .order_by(desc(RawEventAuditRecord.received_at_utc), desc(RawEventAuditRecord.id))
        .limit(safe_limit)
        .offset(safe_offset)
    )
    rows = list((await session.execute(stmt)).scalars().all())
    return (rows, total)


async def count_raw_events_by_source_scopes(
    session: AsyncSession,
    scopes: Sequence[RawEventSourceScope],
    *,
    status: RawEventStatus | None = None,
) -> int:
    """Count raw event records scoped strictly by (source_system, event_type)."""
    scope_pred = build_source_scope_predicate(scopes)
    if scope_pred is None:
        return 0
    predicates: list[ColumnElement[bool]] = [scope_pred]
    if status is not None:
        predicates.append(RawEventAuditRecord.status == status.value)
    stmt = select(func.count()).select_from(RawEventAuditRecord).where(*predicates)
    return int((await session.execute(stmt)).scalar_one() or 0)


async def list_raw_events_for_replay_filter(
    session: AsyncSession,
    *,
    source_system: str | None = None,
    event_type: str | None = None,
    statuses: Sequence[RawEventStatus] = (RawEventStatus.QUARANTINED, RawEventStatus.FAILED),
    quarantine_reason_code: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
    limit: int = 500,
) -> tuple[list[RawEventAuditRecord], int]:
    """List raw_event_audit rows matching a bounded bulk replay filter in chronological order."""
    predicates: list[ColumnElement[bool]] = []
    if statuses:
        predicates.append(RawEventAuditRecord.status.in_([s.value for s in statuses]))
    if source_system and source_system.strip():
        predicates.append(RawEventAuditRecord.source_system == source_system.strip())
    if event_type and event_type.strip():
        predicates.append(func.lower(RawEventAuditRecord.event_type) == event_type.strip().lower())
    if quarantine_reason_code and quarantine_reason_code.strip():
        predicates.append(
            RawEventAuditRecord.quarantine_reason_code == quarantine_reason_code.strip()
        )
    if from_utc is not None:
        predicates.append(RawEventAuditRecord.received_at_utc >= from_utc)
    if to_utc is not None:
        predicates.append(RawEventAuditRecord.received_at_utc <= to_utc)

    safe_limit = max(1, min(limit, 1_000))
    count_stmt = select(func.count()).select_from(RawEventAuditRecord).where(*predicates)
    total = int((await session.execute(count_stmt)).scalar_one() or 0)
    if total == 0:
        return ([], 0)
    stmt = (
        select(RawEventAuditRecord)
        .where(*predicates)
        .order_by(asc(RawEventAuditRecord.received_at_utc), asc(RawEventAuditRecord.id))
        .limit(safe_limit)
    )
    rows = list((await session.execute(stmt)).scalars().all())
    return (rows, total)


async def save_raw_events_batch(
    session: AsyncSession,
    events: Sequence[RawEventAudit],
    *,
    to_record: Callable[[RawEventAudit], RawEventAuditRecord],
    validate_update: Callable[[RawEventAuditRecord, RawEventAudit], DomainError | None],
    apply_update: Callable[[RawEventAuditRecord, RawEventAudit], None],
    duplicate_error: Callable[[RawEventAudit], DomainError],
) -> Result[int, DomainError]:
    """Persist multiple RawEventAudit transitions in a single DB transaction (eliminates N+1 commits)."""
    if not events:
        return Result.ok(0)

    for ev in events:
        size_err = validate_inline_jsonb_payloads(
            request_payload_json=ev.request_payload_json,
            response_payload_json=ev.response_payload_json,
            spill_hint="Spill large payloads to Object Storage via bronze_uri.",
        )
        if size_err is not None:
            return Result.fail(size_err)

    ids = sorted({ev.id for ev in events})
    lock_stmt = (
        select(RawEventAuditRecord)
        .where(RawEventAuditRecord.id.in_(ids))
        .order_by(RawEventAuditRecord.id)
        .with_for_update()
    )
    existing_by_id = {row.id: row for row in (await session.execute(lock_stmt)).scalars().all()}

    for ev in events:
        existing = existing_by_id.get(ev.id)
        if existing is not None:
            err = validate_update(existing, ev)
            if err is not None:
                return Result.fail(err)

    try:
        async with session.begin_nested(), intercept_db_errors():
            for ev in events:
                existing = existing_by_id.get(ev.id)
                if existing is None:
                    rec = to_record(ev)
                    session.add(rec)
                    existing_by_id[ev.id] = rec
                else:
                    apply_update(existing, ev)
            await session.flush()
    except DuplicateEntityError:
        return Result.fail(duplicate_error(events[0]))
    except DatabaseError as exc:
        for row in existing_by_id.values():
            session.expire(row)
        return Result.fail(
            ValidationError(
                code="RAW_EVENT_BATCH_PERSISTENCE_FAILED",
                message=f"Failed to batch-persist {len(events)} RawEventAudit rows: {exc}",
                remediation_hint="Verify RawEventAudit fields satisfy schema constraints.",
            )
        )
    return Result.ok(len(events))


__all__ = [
    "build_source_scope_predicate",
    "count_raw_events_by_source_scopes",
    "list_raw_events_by_source_scopes",
    "list_raw_events_for_replay_filter",
    "save_raw_events_batch",
]
