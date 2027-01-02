"""Bulk batch upsert, tombstone, and group-merge SQLAlchemy helpers for global_entity_map."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import and_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError
from database.interceptors import intercept_db_errors
from entity_map._mappers import gem_entry_to_values
from entity_map.domain import (
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
)
from entity_map.models import GlobalEntityMapRecord
from seedwork import ConflictError, DomainError, Result, ValidationError, require_aware_utc


async def upsert_gem_batch(
    session: AsyncSession, entries: Sequence[GlobalEntityMapEntry]
) -> Result[int, DomainError]:
    """Atomically bulk-upsert GEM rows while protecting DELETED tombstones and monotonic timestamps."""
    if not entries:
        return Result.ok(0)
    deduped: dict[tuple[str, str, str], GlobalEntityMapEntry] = {}
    for item in entries:
        key = (item.connection_id, item.external_entity, item.external_id)
        prev = deduped.get(key)
        if prev is None or item.updated_at_utc >= prev.updated_at_utc:
            deduped[key] = item
    ordered = [deduped[k] for k in sorted(deduped.keys())]
    rows_values = [gem_entry_to_values(e) for e in ordered]
    stmt = pg_insert(GlobalEntityMapRecord).values(rows_values)
    excluded = stmt.excluded
    upsert_stmt = stmt.on_conflict_do_update(
        constraint="uq_gem_external_lookup",
        set_={
            "group_id": excluded.group_id,
            "canonical_row_id": excluded.canonical_row_id,
            "natural_key": excluded.natural_key,
            "parent_group_id": excluded.parent_group_id,
            "lifecycle_state": excluded.lifecycle_state,
            "last_operation": excluded.last_operation,
            "match_status": excluded.match_status,
            "sync_status": excluded.sync_status,
            "last_synced_hash": excluded.last_synced_hash,
            "external_version": excluded.external_version,
            "last_event_at_utc": excluded.last_event_at_utc,
            "last_trace_id": excluded.last_trace_id,
            "last_error_code": excluded.last_error_code,
            "last_error_summary": excluded.last_error_summary,
            "last_synced_at_utc": excluded.last_synced_at_utc,
            "deleted_at_utc": excluded.deleted_at_utc,
            "updated_at_utc": excluded.updated_at_utc,
        },
        where=and_(
            GlobalEntityMapRecord.lifecycle_state != GemLifecycleState.DELETED.value,
            GlobalEntityMapRecord.updated_at_utc <= excluded.updated_at_utc,
        ),
    )
    try:
        async with session.begin_nested(), intercept_db_errors():
            await session.execute(upsert_stmt)
    except DatabaseError as exc:
        return Result.fail(
            ValidationError(
                code="GEM_BATCH_UPSERT_FAILED",
                message=f"Bulk GEM upsert failed: {exc}",
                remediation_hint="Inspect batch entries for constraint violations.",
            )
        )
    return Result.ok(len(ordered))


async def tombstone_gem_group(
    session: AsyncSession,
    *,
    entity_type: str,
    group_id: str,
    deleted_at_utc: datetime,
    trace_id: str | None = None,
) -> Result[int, DomainError]:
    """Mark all GEM rows in ``group_id`` as DELETED tombstones (never hard-deleted)."""
    ts_err = require_aware_utc(deleted_at_utc, "deleted_at_utc")
    if ts_err is not None:
        return Result.fail(ts_err)
    utc_del = deleted_at_utc.astimezone(UTC)
    values: dict[str, object] = {
        "lifecycle_state": GemLifecycleState.DELETED.value,
        "last_operation": GemOperation.DELETE.value,
        "sync_status": GemSyncStatus.SYNCED.value,
        "deleted_at_utc": utc_del,
        "last_error_code": None,
        "last_error_summary": None,
        "updated_at_utc": utc_del,
    }
    if trace_id and trace_id.strip():
        values["last_trace_id"] = trace_id.strip()[:128]
    stmt = (
        update(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
            GlobalEntityMapRecord.group_id == group_id.strip(),
        )
        .values(**values)
        .returning(GlobalEntityMapRecord.id)
    )
    async with session.begin_nested(), intercept_db_errors():
        updated_ids = (await session.scalars(stmt)).all()
    return Result.ok(len(updated_ids))


async def merge_gem_groups(
    session: AsyncSession,
    *,
    entity_type: str,
    source_group_id: str,
    target_group_id: str,
    merged_at_utc: datetime,
    trace_id: str | None = None,
) -> Result[int, DomainError]:
    """Re-point ACTIVE GEM rows from ``source_group_id`` onto ``target_group_id``."""
    src = source_group_id.strip()
    tgt = target_group_id.strip()
    if not src or not tgt or src == tgt:
        return Result.fail(
            ConflictError(
                code="INVALID_GROUP_MERGE",
                message="source_group_id and target_group_id must be distinct non-empty IDs.",
                remediation_hint="Select two different GEM groups to merge.",
            )
        )
    ts_err = require_aware_utc(merged_at_utc, "merged_at_utc")
    if ts_err is not None:
        return Result.fail(ts_err)
    utc_ts = merged_at_utc.astimezone(UTC)
    values: dict[str, object] = {
        "group_id": tgt,
        "match_status": GemMatchStatus.MATCHED.value,
        "updated_at_utc": utc_ts,
    }
    if trace_id and trace_id.strip():
        values["last_trace_id"] = trace_id.strip()[:128]
    stmt = (
        update(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
            GlobalEntityMapRecord.group_id == src,
            GlobalEntityMapRecord.lifecycle_state == GemLifecycleState.ACTIVE.value,
        )
        .values(**values)
        .returning(GlobalEntityMapRecord.id)
    )
    async with session.begin_nested(), intercept_db_errors():
        moved_ids = (await session.scalars(stmt)).all()
    return Result.ok(len(moved_ids))


__all__ = ["merge_gem_groups", "tombstone_gem_group", "upsert_gem_batch"]
