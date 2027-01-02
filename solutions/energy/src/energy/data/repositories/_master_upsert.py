"""Shared row-locked upsert, group lifecycle, and keyset-paging helpers for master-data repos."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy import Select, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy.data.tables import (
    ConsumerRecord,
    GridTopologyRecord,
    PremiseRecord,
    ServicePointRecord,
)
from energy.domain.models import EntityRecordLifecycleState
from seedwork import ConflictError, DomainError, Result, ValidationError, require_aware_utc

SERIAL_CHUNK_SIZE = 5000


def concurrent_conflict(entity: str, key: str) -> ConflictError:
    """Build deterministic conflict error for concurrent master-data business-key races."""
    return ConflictError(
        code="CONCURRENT_MASTER_DATA_CONFLICT",
        message=f"Concurrent {entity} upsert conflict for business key '{key}'.",
        remediation_hint="Retry the sync page so the upsert serializes cleanly.",
    )


def invalid_lineage_ref(entity: str, key: str) -> ValidationError:
    """Build validation error when lineage FKs point to missing connection or raw-event rows."""
    return ValidationError(
        code="INVALID_LINEAGE_REFERENCE",
        message=f"{entity} '{key}' references a non-existent source_connection_id or source_event_id.",
        remediation_hint="Verify parent connection and raw event audit records exist.",
    )


async def upsert_by_business_key[TRecord, TDomain](
    *,
    session: AsyncSession,
    lock_stmt: Select[TRecord],
    entity_name: str,
    business_key: str,
    new_record: Callable[[], TRecord],
    apply_fields: Callable[[TRecord], None],
    to_domain: Callable[[TRecord], TDomain],
) -> Result[TDomain, DomainError]:
    """Perform a SELECT FOR UPDATE + nested SAVEPOINT upsert for a natural business key."""
    existing = (await session.execute(lock_stmt)).scalar_one_or_none()
    try:
        async with session.begin_nested(), intercept_db_errors():
            if existing is None:
                record = new_record()
                apply_fields(record)
                session.add(record)
                await session.flush()
                return Result.ok(to_domain(record))
            apply_fields(existing)
            await session.flush()
            return Result.ok(to_domain(existing))
    except DuplicateEntityError:
        return Result.fail(concurrent_conflict(entity_name, business_key))
    except ForeignKeyViolationError:
        return Result.fail(invalid_lineage_ref(entity_name, business_key))


async def get_by_connection_external_row[
    TRecord: (ConsumerRecord, PremiseRecord, ServicePointRecord, GridTopologyRecord),
    TDomain,
](
    session: AsyncSession,
    record_cls: type[TRecord],
    *,
    connection_id: str,
    external_entity_id: str,
    to_domain: Callable[[TRecord], TDomain],
) -> TDomain | None:
    """Fetch one per-app canonical record by ``(source_connection_id, external_entity_id)``."""
    stmt = select(record_cls).where(
        record_cls.source_connection_id == connection_id.strip(),
        record_cls.external_entity_id == external_entity_id.strip(),
    )
    record = (await session.execute(stmt)).scalar_one_or_none()
    return None if record is None else to_domain(record)


async def list_group_rows[
    TRecord: (ConsumerRecord, PremiseRecord, ServicePointRecord, GridTopologyRecord),
    TDomain,
](
    session: AsyncSession,
    record_cls: type[TRecord],
    *,
    group_id: str,
    to_domain: Callable[[TRecord], TDomain],
) -> Sequence[TDomain]:
    """List all per-app rows sharing ``group_id`` with primary row first."""
    stmt = (
        select(record_cls)
        .where(record_cls.group_id == group_id.strip())
        .order_by(record_cls.is_primary.desc(), record_cls.source_connection_id.asc())
    )
    rows = (await session.execute(stmt)).scalars().all()
    return [to_domain(row) for row in rows]


async def list_primary_active_page[
    TRecord: (ConsumerRecord, PremiseRecord, ServicePointRecord, GridTopologyRecord),
    TDomain,
](
    session: AsyncSession,
    record_cls: type[TRecord],
    *,
    after_id: str | None,
    limit: int,
    to_domain: Callable[[TRecord], TDomain],
) -> Sequence[TDomain]:
    """Keyset-paginate ACTIVE primary canonical rows ordered by primary key ``id``."""
    clamped = max(1, min(limit, 1000))
    stmt = select(record_cls).where(
        record_cls.is_primary.is_(True),
        record_cls.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
    )
    if after_id and after_id.strip():
        stmt = stmt.where(record_cls.id > after_id.strip())
    stmt = stmt.order_by(record_cls.id.asc()).limit(clamped)
    rows = (await session.execute(stmt)).scalars().all()
    return [to_domain(row) for row in rows]


async def tombstone_group_rows[
    TRecord: (ConsumerRecord, PremiseRecord, ServicePointRecord, GridTopologyRecord)
](
    session: AsyncSession,
    record_cls: type[TRecord],
    *,
    group_id: str,
    updated_at_utc: datetime,
    extra_values: Mapping[str, object] = {},
) -> Result[int, DomainError]:
    """Soft-delete all per-app rows in ``group_id`` inside a nested SAVEPOINT."""
    ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
    if ts_err is not None:
        return Result.fail(ts_err)
    values: dict[str, object] = {
        "record_lifecycle_state": EntityRecordLifecycleState.DELETED.value,
        "updated_at_utc": updated_at_utc.astimezone(UTC),
        **extra_values,
    }
    stmt = (
        update(record_cls)
        .where(record_cls.group_id == group_id.strip())
        .values(**values)
        .returning(record_cls.id)
    )
    async with session.begin_nested(), intercept_db_errors():
        updated_ids = (await session.scalars(stmt)).all()
    return Result.ok(len(updated_ids))


async def reassign_group_rows[
    TRecord: (ConsumerRecord, PremiseRecord, ServicePointRecord, GridTopologyRecord)
](
    session: AsyncSession,
    record_cls: type[TRecord],
    *,
    from_group_id: str,
    to_group_id: str,
    updated_at_utc: datetime,
) -> Result[int, DomainError]:
    """Merge per-app rows from ``from_group_id`` into ``to_group_id`` (demoting ``is_primary``)."""
    ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
    if ts_err is not None:
        return Result.fail(ts_err)
    stmt = (
        update(record_cls)
        .where(record_cls.group_id == from_group_id.strip())
        .values(
            group_id=to_group_id.strip(),
            is_primary=False,
            updated_at_utc=updated_at_utc.astimezone(UTC),
        )
        .returning(record_cls.id)
    )
    async with session.begin_nested(), intercept_db_errors():
        updated_ids = (await session.scalars(stmt)).all()
    return Result.ok(len(updated_ids))
