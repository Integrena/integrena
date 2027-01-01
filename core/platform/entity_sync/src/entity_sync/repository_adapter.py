"""Generic repository-backed SyncableEntityAdapterPort eliminating per-entity boilerplate."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from typing import Protocol

from entity_sync._enums import PREVIEW_GROUP_ID
from entity_sync.contracts import (
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    SyncableEntityRecord,
)
from entity_sync.ports import PiiMaskers, SyncableEntityAdapterPort
from seedwork import DomainError, JsonDict, Result


class SyncableEntityRepoPort[EntityT](Protocol):
    """Minimal repository contract shared by all GEM-synced entity repositories."""

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> EntityT | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[EntityT]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def list_primary_page(self, *, after_id: str | None, limit: int) -> Sequence[EntityT]: ...


type InboundBuilderFn[EntityT] = Callable[
    [EntityCrudInboundCommand, str, datetime | None, str | None],
    Result[EntityT, DomainError],
]
type OutboundBuilderFn[EntityT] = Callable[
    [EntitySyncOutboundIntent, str, str | None, datetime],
    Result[EntityT, DomainError],
]
type PersistEntityFn[EntityT] = Callable[[EntityT], Awaitable[Result[EntityT, DomainError]]]
type UpsertInboundOverrideFn = Callable[
    [EntityCrudInboundCommand, str, datetime, str | None],
    Awaitable[Result[SyncableEntityRecord, DomainError]],
]
type UpsertOutboundOverrideFn = Callable[
    [EntitySyncOutboundIntent, str, str | None, datetime],
    Awaitable[Result[SyncableEntityRecord, DomainError]],
]
type SerializeRowFn = Callable[[SyncableEntityRecord, bool, PiiMaskers | None], EntityAppRowDto]


def default_serialize_app_row(
    record: SyncableEntityRecord,
    all_sync_fields: tuple[str, ...],
) -> EntityAppRowDto:
    """Default non-PII serializer mapping declared sync fields to strings."""
    raw = record.sync_fields
    fields: dict[str, str | None] = {
        key: (None if raw.get(key) is None else str(raw.get(key))) for key in all_sync_fields
    }
    return EntityAppRowDto.from_record(record, fields)


class RepositorySyncAdapter[EntityT](SyncableEntityAdapterPort):
    """Generic SyncableEntityAdapterPort delegating GEM CRUD persistence to a repository."""

    def __init__(
        self,
        *,
        entity_type: str,
        natural_key_field: str,
        all_sync_fields: tuple[str, ...],
        outbound_endpoints: Mapping[str, str],
        repo: SyncableEntityRepoPort[EntityT],
        find_group_id: Callable[[str], Awaitable[str | None]],
        to_record: Callable[[EntityT], SyncableEntityRecord],
        to_sync_fields: Callable[[EntityT], JsonDict],
        build_inbound: InboundBuilderFn[EntityT],
        build_outbound: OutboundBuilderFn[EntityT] | None = None,
        persist: PersistEntityFn[EntityT] | None = None,
        upsert_inbound_override: UpsertInboundOverrideFn | None = None,
        upsert_outbound_override: UpsertOutboundOverrideFn | None = None,
        contains_pii: bool = False,
        extract_parent_ref_fn: Callable[[JsonDict], ParentEntityRef | None] | None = None,
        serialize_row_fn: SerializeRowFn | None = None,
    ) -> None:
        if upsert_inbound_override is None and persist is None:
            raise ValueError(
                "RepositorySyncAdapter requires 'persist' or 'upsert_inbound_override'."
            )
        if upsert_outbound_override is None and (build_outbound is None or persist is None):
            raise ValueError(
                "RepositorySyncAdapter requires ('build_outbound' and 'persist') "
                "or 'upsert_outbound_override'."
            )
        self._entity_type = entity_type
        self._natural_key_field = natural_key_field
        self._all_sync_fields = all_sync_fields
        self._outbound_endpoints = outbound_endpoints
        self._repo = repo
        self._find_group_id = find_group_id
        self._to_record = to_record
        self._to_sync_fields = to_sync_fields
        self._build_inbound = build_inbound
        self._build_outbound = build_outbound
        self._persist = persist
        self._upsert_inbound_override = upsert_inbound_override
        self._upsert_outbound_override = upsert_outbound_override
        self._contains_pii = contains_pii
        self._extract_parent_ref_fn = extract_parent_ref_fn
        self._serialize_row_fn = serialize_row_fn

    @property
    def entity_type(self) -> str:
        return self._entity_type

    @property
    def natural_key_field(self) -> str:
        return self._natural_key_field

    @property
    def contains_pii(self) -> bool:
        return self._contains_pii

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return self._all_sync_fields

    @property
    def outbound_endpoints(self) -> Mapping[str, str]:
        return self._outbound_endpoints

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        return (
            self._extract_parent_ref_fn(payload)
            if self._extract_parent_ref_fn is not None
            else None
        )

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        built = self._build_inbound(cmd, PREVIEW_GROUP_ID, cmd.source_updated_at_utc, None)
        return (
            Result.ok(self._to_sync_fields(built.unwrap()))
            if built.is_ok
            else Result.fail(built.unwrap_err())
        )

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None:
        return await self._find_group_id(natural_key)

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        found = await self._repo.get_by_connection_external(
            connection_id=connection_id, external_entity_id=external_id
        )
        return self._to_record(found) if found is not None else None

    async def _save_built(
        self, built: Result[EntityT, DomainError]
    ) -> Result[SyncableEntityRecord, DomainError]:
        if built.is_err:
            return Result.fail(built.unwrap_err())
        if self._persist is None:
            raise RuntimeError("RepositorySyncAdapter.persist is not configured.")
        saved = await self._persist(built.unwrap())
        return (
            Result.ok(self._to_record(saved.unwrap()))
            if saved.is_ok
            else Result.fail(saved.unwrap_err())
        )

    async def upsert_inbound(
        self,
        cmd: EntityCrudInboundCommand,
        *,
        group_id: str,
        now_utc: datetime,
        existing_id: str | None,
    ) -> Result[SyncableEntityRecord, DomainError]:
        if self._upsert_inbound_override is not None:
            return await self._upsert_inbound_override(cmd, group_id, now_utc, existing_id)
        return await self._save_built(self._build_inbound(cmd, group_id, now_utc, existing_id))

    async def upsert_outbound_target(
        self,
        intent: EntitySyncOutboundIntent,
        *,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        if self._upsert_outbound_override is not None:
            return await self._upsert_outbound_override(
                intent, target_external_id, existing_id, now_utc
            )
        if self._build_outbound is None:
            raise RuntimeError("RepositorySyncAdapter.build_outbound is not configured.")
        return await self._save_built(
            self._build_outbound(intent, target_external_id, existing_id, now_utc)
        )

    async def list_by_group(self, group_id: str) -> Sequence[SyncableEntityRecord]:
        return [self._to_record(item) for item in await self._repo.list_by_group(group_id)]

    async def tombstone_by_group(
        self, *, group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        return await self._repo.tombstone_by_group(group_id=group_id, updated_at_utc=now_utc)

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        return await self._repo.reassign_group(
            from_group_id=from_group_id, to_group_id=to_group_id, updated_at_utc=now_utc
        )

    async def list_page_after(
        self, *, after_id: str | None, limit: int
    ) -> Sequence[SyncableEntityRecord]:
        return [
            self._to_record(item)
            for item in await self._repo.list_primary_page(after_id=after_id, limit=limit)
        ]

    def serialize_app_row(
        self,
        record: SyncableEntityRecord,
        *,
        masked: bool,
        maskers: PiiMaskers | None = None,
    ) -> EntityAppRowDto:
        if self._serialize_row_fn is not None:
            return self._serialize_row_fn(record, masked, maskers)
        return default_serialize_app_row(record, self._all_sync_fields)


__all__ = [
    "RepositorySyncAdapter",
    "SyncableEntityRepoPort",
    "default_serialize_app_row",
]
