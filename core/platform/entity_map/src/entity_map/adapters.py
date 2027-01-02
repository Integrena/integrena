"""Explicit SQLAlchemy Data Mapper repository for global_entity_map."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from sqlalchemy import Select, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from entity_map._batch_adapters import merge_gem_groups, tombstone_gem_group, upsert_gem_batch
from entity_map._mappers import (
    apply_gem_reassignment,
    apply_gem_sync_update,
    gem_conflict_error,
    gem_entry_to_domain,
    gem_entry_to_values,
    gem_not_found_error,
    validate_gem_upsert,
)
from entity_map.domain import GemSyncStatus, GlobalEntityMapEntry
from entity_map.models import GlobalEntityMapRecord
from entity_map.ports import GlobalEntityMapRepositoryPort
from seedwork import DomainError, Result, TransientError, ValidationError


def _lock_by_external_stmt(
    *, connection_id: str, external_entity: str, external_id: str
) -> Select[GlobalEntityMapRecord]:
    return (
        select(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.connection_id == connection_id.strip(),
            GlobalEntityMapRecord.external_entity == external_entity.strip(),
            GlobalEntityMapRecord.external_id == external_id.strip(),
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


class SqlAlchemyGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """PostgreSQL repository for the GOLD-Standard Global Entity Map (GEM) crosswalk table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def resolve_by_external(
        self, *, connection_id: str, external_entity: str, external_id: str
    ) -> GlobalEntityMapEntry | None:
        stmt = select(GlobalEntityMapRecord).where(
            GlobalEntityMapRecord.connection_id == connection_id.strip(),
            GlobalEntityMapRecord.external_entity == external_entity.strip(),
            GlobalEntityMapRecord.external_id == external_id.strip(),
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else gem_entry_to_domain(record)

    async def resolve_by_system_external(
        self, *, entity_type: str, external_system: str, external_id: str
    ) -> GlobalEntityMapEntry | None:
        stmt = (
            select(GlobalEntityMapRecord)
            .where(
                GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
                GlobalEntityMapRecord.external_system == external_system.strip().lower(),
                GlobalEntityMapRecord.external_id == external_id.strip(),
            )
            .order_by(GlobalEntityMapRecord.updated_at_utc.desc())
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else gem_entry_to_domain(record)

    async def find_by_natural_key(
        self, *, entity_type: str, natural_key: str
    ) -> Sequence[GlobalEntityMapEntry]:
        stmt = (
            select(GlobalEntityMapRecord)
            .where(
                GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
                GlobalEntityMapRecord.natural_key == natural_key.strip(),
            )
            .order_by(
                GlobalEntityMapRecord.is_origin.desc(),
                GlobalEntityMapRecord.created_at_utc.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def list_by_group(
        self, *, entity_type: str, group_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        stmt = (
            select(GlobalEntityMapRecord)
            .where(
                GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
                GlobalEntityMapRecord.group_id == group_id.strip(),
            )
            .order_by(
                GlobalEntityMapRecord.is_origin.desc(),
                GlobalEntityMapRecord.external_system.asc(),
                GlobalEntityMapRecord.external_id.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def list_by_group_for_connection(
        self, *, entity_type: str, group_id: str, connection_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        stmt = (
            select(GlobalEntityMapRecord)
            .where(
                GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
                GlobalEntityMapRecord.group_id == group_id.strip(),
                GlobalEntityMapRecord.connection_id == connection_id.strip(),
            )
            .order_by(GlobalEntityMapRecord.created_at_utc.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def list_by_groups_for_connection(
        self, *, entity_type: str, group_ids: Sequence[str], connection_id: str
    ) -> Mapping[str, Sequence[GlobalEntityMapEntry]]:
        cleaned = list(dict.fromkeys(g.strip() for g in group_ids if g.strip()))
        if not cleaned:
            return {}
        et = entity_type.strip().upper()
        cid = connection_id.strip()
        grouped: dict[str, list[GlobalEntityMapEntry]] = {}
        for offset in range(0, len(cleaned), 500):
            chunk = cleaned[offset : offset + 500]
            stmt = (
                select(GlobalEntityMapRecord)
                .where(
                    GlobalEntityMapRecord.entity_type == et,
                    GlobalEntityMapRecord.group_id.in_(chunk),
                    GlobalEntityMapRecord.connection_id == cid,
                )
                .order_by(GlobalEntityMapRecord.created_at_utc.asc())
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                grouped.setdefault(row.group_id, []).append(gem_entry_to_domain(row))
        return grouped

    async def list_for_canonical_row(
        self, *, entity_type: str, canonical_row_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        stmt = (
            select(GlobalEntityMapRecord)
            .where(
                GlobalEntityMapRecord.entity_type == entity_type.strip().upper(),
                GlobalEntityMapRecord.canonical_row_id == canonical_row_id.strip(),
            )
            .order_by(GlobalEntityMapRecord.created_at_utc.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def list_by_sync_status(
        self,
        *,
        sync_statuses: Sequence[GemSyncStatus],
        entity_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[GlobalEntityMapEntry]:
        if not sync_statuses:
            return ()
        clamped = max(1, min(limit, 500))
        stmt = select(GlobalEntityMapRecord).where(
            GlobalEntityMapRecord.sync_status.in_([s.value for s in sync_statuses])
        )
        if entity_type is not None and entity_type.strip():
            stmt = stmt.where(GlobalEntityMapRecord.entity_type == entity_type.strip().upper())
        stmt = stmt.order_by(GlobalEntityMapRecord.updated_at_utc.desc()).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def search(
        self, *, query: str, entity_type: str | None = None, limit: int = 50
    ) -> Sequence[GlobalEntityMapEntry]:
        cleaned = query.strip()
        if not cleaned:
            return ()
        clamped = max(1, min(limit, 200))
        stmt = select(GlobalEntityMapRecord).where(
            or_(
                GlobalEntityMapRecord.external_id == cleaned,
                GlobalEntityMapRecord.natural_key == cleaned,
                GlobalEntityMapRecord.group_id == cleaned,
                GlobalEntityMapRecord.canonical_row_id == cleaned,
            )
        )
        if entity_type is not None and entity_type.strip():
            stmt = stmt.where(GlobalEntityMapRecord.entity_type == entity_type.strip().upper())
        stmt = stmt.order_by(GlobalEntityMapRecord.updated_at_utc.desc()).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        insert_stmt = (
            pg_insert(GlobalEntityMapRecord)
            .values(**gem_entry_to_values(entry))
            .on_conflict_do_nothing(constraint="uq_gem_external_lookup")
            .returning(GlobalEntityMapRecord)
        )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                inserted = (await self._session.scalars(insert_stmt)).one_or_none()
        except DuplicateEntityError as exc:
            return Result.fail(
                gem_conflict_error(
                    entity_type=entry.entity_type,
                    connection_id=entry.connection_id,
                    external_id=entry.external_id,
                    constraint_name=exc.constraint_name,
                )
            )
        if inserted is not None:
            return Result.ok(gem_entry_to_domain(inserted))

        existing = (
            await self._session.execute(
                _lock_by_external_stmt(
                    connection_id=entry.connection_id,
                    external_entity=entry.external_entity,
                    external_id=entry.external_id,
                )
            )
        ).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                TransientError(
                    code="GEM_UPSERT_RACE",
                    message=f"Conflicting GEM '{entry.external_id}' vanished during lock acquisition.",
                    remediation_hint="Retry GEM operation.",
                )
            )
        err = validate_gem_upsert(existing, entry)
        if err is not None:
            return Result.fail(err)

        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_gem_sync_update(existing, entry)
                await self._session.flush()
        except DatabaseError as exc:
            self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="GEM_PERSISTENCE_FAILED",
                    message=f"Failed to update GEM entry '{entry.external_id}': {exc}",
                    remediation_hint="Verify GEM fields satisfy schema constraints.",
                )
            )
        return Result.ok(gem_entry_to_domain(existing))

    async def upsert_batch(
        self, entries: Sequence[GlobalEntityMapEntry]
    ) -> Result[int, DomainError]:
        return await upsert_gem_batch(self._session, entries)

    async def tombstone_group(
        self,
        *,
        entity_type: str,
        group_id: str,
        deleted_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]:
        return await tombstone_gem_group(
            self._session,
            entity_type=entity_type,
            group_id=group_id,
            deleted_at_utc=deleted_at_utc,
            trace_id=trace_id,
        )

    async def merge_groups(
        self,
        *,
        entity_type: str,
        source_group_id: str,
        target_group_id: str,
        merged_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]:
        return await merge_gem_groups(
            self._session,
            entity_type=entity_type,
            source_group_id=source_group_id,
            target_group_id=target_group_id,
            merged_at_utc=merged_at_utc,
            trace_id=trace_id,
        )

    async def reassign_external_id(
        self, *, entry_id: str, new_external_id: str, updated_at_utc: datetime
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        stmt = (
            select(GlobalEntityMapRecord)
            .where(GlobalEntityMapRecord.id == entry_id.strip())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            return Result.fail(gem_not_found_error(entry_id=entry_id))
        reassigned_res = gem_entry_to_domain(existing).with_reassigned_external_id(
            new_external_id=new_external_id, updated_at_utc=updated_at_utc
        )
        if reassigned_res.is_err:
            return reassigned_res
        reassigned = reassigned_res.unwrap()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_gem_reassignment(existing, reassigned)
                await self._session.flush()
        except DuplicateEntityError as exc:
            return Result.fail(
                gem_conflict_error(
                    entity_type=reassigned.entity_type,
                    connection_id=reassigned.connection_id,
                    external_id=reassigned.external_id,
                    constraint_name=exc.constraint_name,
                )
            )
        return Result.ok(gem_entry_to_domain(existing))


__all__ = ["SqlAlchemyGlobalEntityMapRepository"]
