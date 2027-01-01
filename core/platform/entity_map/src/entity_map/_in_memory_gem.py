"""PostgreSQL-parity in-memory GlobalEntityMapRepositoryPort for pure unit testing."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from entity_map.domain import (
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
)
from entity_map.ports import GlobalEntityMapRepositoryPort
from seedwork import ConflictError, DomainError, NotFoundError, Result, require_aware_utc


class InMemoryGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """In-memory implementation of GlobalEntityMapRepositoryPort with PG16 constraint parity."""

    def __init__(self, entries: Sequence[GlobalEntityMapEntry] = ()) -> None:
        self._by_id: dict[str, GlobalEntityMapEntry] = {entry.id: entry for entry in entries}

    async def resolve_by_external(
        self, *, connection_id: str, external_entity: str, external_id: str
    ) -> GlobalEntityMapEntry | None:
        c, e, x = connection_id.strip(), external_entity.strip(), external_id.strip()
        for entry in self._by_id.values():
            if entry.connection_id == c and entry.external_entity == e and entry.external_id == x:
                return entry
        return None

    async def resolve_by_system_external(
        self, *, entity_type: str, external_system: str, external_id: str
    ) -> GlobalEntityMapEntry | None:
        et, sys_name, ext = (
            entity_type.strip().upper(),
            external_system.strip().lower(),
            external_id.strip(),
        )
        matches = [
            e
            for e in self._by_id.values()
            if e.entity_type == et and e.external_system == sys_name and e.external_id == ext
        ]
        if not matches:
            return None
        matches.sort(key=lambda e: e.updated_at_utc, reverse=True)
        return matches[0]

    async def find_by_natural_key(
        self, *, entity_type: str, natural_key: str
    ) -> Sequence[GlobalEntityMapEntry]:
        et, nk = entity_type.strip().upper(), natural_key.strip()
        matches = [e for e in self._by_id.values() if e.entity_type == et and e.natural_key == nk]
        matches.sort(key=lambda e: (not e.is_origin, e.created_at_utc))
        return matches

    async def list_by_group(
        self, *, entity_type: str, group_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        et, gid = entity_type.strip().upper(), group_id.strip()
        matches = [e for e in self._by_id.values() if e.entity_type == et and e.group_id == gid]
        matches.sort(key=lambda e: (not e.is_origin, e.external_system, e.external_id))
        return matches

    async def list_by_group_for_connection(
        self, *, entity_type: str, group_id: str, connection_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        et, gid, cid = entity_type.strip().upper(), group_id.strip(), connection_id.strip()
        matches = [
            e
            for e in self._by_id.values()
            if e.entity_type == et and e.group_id == gid and e.connection_id == cid
        ]
        matches.sort(key=lambda e: e.created_at_utc)
        return matches

    async def list_by_groups_for_connection(
        self, *, entity_type: str, group_ids: Sequence[str], connection_id: str
    ) -> Mapping[str, Sequence[GlobalEntityMapEntry]]:
        wanted = {g.strip() for g in group_ids if g.strip()}
        if not wanted:
            return {}
        et, cid = entity_type.strip().upper(), connection_id.strip()
        grouped: dict[str, list[GlobalEntityMapEntry]] = {}
        for entry in self._by_id.values():
            if entry.entity_type == et and entry.connection_id == cid and entry.group_id in wanted:
                grouped.setdefault(entry.group_id, []).append(entry)
        for entries in grouped.values():
            entries.sort(key=lambda e: e.created_at_utc)
        return grouped

    async def list_for_canonical_row(
        self, *, entity_type: str, canonical_row_id: str
    ) -> Sequence[GlobalEntityMapEntry]:
        et, cid = entity_type.strip().upper(), canonical_row_id.strip()
        matches = [
            e for e in self._by_id.values() if e.entity_type == et and e.canonical_row_id == cid
        ]
        matches.sort(key=lambda e: e.created_at_utc)
        return matches

    async def list_by_sync_status(
        self,
        *,
        sync_statuses: Sequence[GemSyncStatus],
        entity_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[GlobalEntityMapEntry]:
        wanted = set(sync_statuses)
        et = entity_type.strip().upper() if entity_type and entity_type.strip() else None
        matches = [
            e
            for e in self._by_id.values()
            if e.sync_status in wanted and (et is None or e.entity_type == et)
        ]
        matches.sort(key=lambda e: e.updated_at_utc, reverse=True)
        return matches[: max(1, min(limit, 500))]

    async def search(
        self, *, query: str, entity_type: str | None = None, limit: int = 50
    ) -> Sequence[GlobalEntityMapEntry]:
        q = query.strip()
        if not q:
            return ()
        et = entity_type.strip().upper() if entity_type and entity_type.strip() else None
        matches = [
            e
            for e in self._by_id.values()
            if (et is None or e.entity_type == et)
            and q in (e.external_id, e.natural_key, e.group_id, e.canonical_row_id)
        ]
        matches.sort(key=lambda e: e.updated_at_utc, reverse=True)
        return matches[: max(1, min(limit, 200))]

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        existing = await self.resolve_by_external(
            connection_id=entry.connection_id,
            external_entity=entry.external_entity,
            external_id=entry.external_id,
        )
        if existing is None:
            self._by_id[entry.id] = entry
            return Result.ok(entry)
        if (
            existing.lifecycle_state is GemLifecycleState.DELETED
            and entry.lifecycle_state is not GemLifecycleState.DELETED
        ):
            return Result.fail(
                ConflictError(
                    code="GEM_TOMBSTONED_RESURRECTION_BLOCKED",
                    message="Tombstoned GEM mapping cannot accept late updates.",
                    remediation_hint="Discard delayed retries for deleted records.",
                )
            )
        if entry.updated_at_utc < existing.updated_at_utc:
            return Result.fail(
                ConflictError(
                    code="STALE_GEM_UPDATE",
                    message="Incoming GEM entry precedes persisted updated_at_utc.",
                    remediation_hint="Discard stale GEM sync updates.",
                )
            )
        merged = replace(
            entry,
            id=existing.id,
            created_at_utc=existing.created_at_utc,
            is_origin=existing.is_origin,
            last_synced_hash=(
                entry.last_synced_hash
                if entry.last_synced_hash is not None
                else existing.last_synced_hash
            ),
            last_synced_at_utc=(
                entry.last_synced_at_utc
                if entry.last_synced_hash is not None
                else existing.last_synced_at_utc
            ),
        )
        self._by_id[existing.id] = merged
        return Result.ok(merged)

    async def upsert_batch(
        self, entries: Sequence[GlobalEntityMapEntry]
    ) -> Result[int, DomainError]:
        count = 0
        for item in entries:
            if (await self.upsert(item)).is_ok:
                count += 1
        return Result.ok(count)

    async def tombstone_group(
        self,
        *,
        entity_type: str,
        group_id: str,
        deleted_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(deleted_at_utc, "deleted_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_del = deleted_at_utc.astimezone(UTC)
        et, gid = entity_type.strip().upper(), group_id.strip()
        updated = 0
        for entry_id, entry in list(self._by_id.items()):
            if entry.entity_type == et and entry.group_id == gid:
                self._by_id[entry_id] = replace(
                    entry,
                    lifecycle_state=GemLifecycleState.DELETED,
                    last_operation=GemOperation.DELETE,
                    sync_status=GemSyncStatus.SYNCED,
                    deleted_at_utc=utc_del,
                    last_trace_id=trace_id or entry.last_trace_id,
                    last_error_code=None,
                    last_error_summary=None,
                    updated_at_utc=utc_del,
                )
                updated += 1
        return Result.ok(updated)

    async def merge_groups(
        self,
        *,
        entity_type: str,
        source_group_id: str,
        target_group_id: str,
        merged_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]:
        src, tgt = source_group_id.strip(), target_group_id.strip()
        if not src or not tgt or src == tgt:
            return Result.fail(
                ConflictError(
                    code="INVALID_GROUP_MERGE",
                    message="source_group_id and target_group_id must be distinct.",
                    remediation_hint="Provide two distinct group IDs.",
                )
            )
        et = entity_type.strip().upper()
        utc_ts = merged_at_utc.astimezone(UTC)
        moved = 0
        for entry_id, entry in list(self._by_id.items()):
            if (
                entry.entity_type == et
                and entry.group_id == src
                and entry.lifecycle_state is GemLifecycleState.ACTIVE
            ):
                self._by_id[entry_id] = replace(
                    entry,
                    group_id=tgt,
                    match_status=GemMatchStatus.MATCHED,
                    last_trace_id=trace_id or entry.last_trace_id,
                    updated_at_utc=utc_ts,
                )
                moved += 1
        return Result.ok(moved)

    async def reassign_external_id(
        self, *, entry_id: str, new_external_id: str, updated_at_utc: datetime
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        existing = self._by_id.get(entry_id.strip())
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="GEM_NOT_FOUND",
                    message=f"No GEM mapping found with id '{entry_id}'.",
                    remediation_hint="Create the GEM entry first.",
                )
            )
        conflict = await self.resolve_by_external(
            connection_id=existing.connection_id,
            external_entity=existing.external_entity,
            external_id=new_external_id,
        )
        if conflict is not None and conflict.id != existing.id:
            return Result.fail(
                ConflictError(
                    code="GEM_CONFLICT",
                    message=f"external_id '{new_external_id}' already mapped.",
                    remediation_hint="Choose a unique external_id.",
                )
            )
        reassigned_res = existing.with_reassigned_external_id(
            new_external_id=new_external_id, updated_at_utc=updated_at_utc
        )
        if reassigned_res.is_err:
            return reassigned_res
        updated = reassigned_res.unwrap()
        self._by_id[existing.id] = updated
        return Result.ok(updated)


__all__ = ["InMemoryGlobalEntityMapRepository"]
