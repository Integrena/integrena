"""Repository Protocols for the Global Entity Map (GEM) and cross-app EntitySyncRoute registry."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol

from entity_map.domain import EntitySyncRoute, GemSyncStatus, GlobalEntityMapEntry
from seedwork import DomainError, Result


class GlobalEntityMapRepositoryPort(Protocol):
    """Port for the hub-and-spoke Global Entity Map (GEM) crosswalk table."""

    async def resolve_by_external(
        self,
        *,
        connection_id: str,
        external_entity: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None: ...

    async def resolve_by_system_external(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None: ...

    async def find_by_natural_key(
        self,
        *,
        entity_type: str,
        natural_key: str,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def list_by_group(
        self,
        *,
        entity_type: str,
        group_id: str,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def list_by_group_for_connection(
        self,
        *,
        entity_type: str,
        group_id: str,
        connection_id: str,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def list_by_groups_for_connection(
        self,
        *,
        entity_type: str,
        group_ids: Sequence[str],
        connection_id: str,
    ) -> Mapping[str, Sequence[GlobalEntityMapEntry]]: ...

    async def list_for_canonical_row(
        self,
        *,
        entity_type: str,
        canonical_row_id: str,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def list_by_sync_status(
        self,
        *,
        sync_statuses: Sequence[GemSyncStatus],
        entity_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def search(
        self,
        *,
        query: str,
        entity_type: str | None = None,
        limit: int = 50,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]: ...

    async def upsert_batch(
        self, entries: Sequence[GlobalEntityMapEntry]
    ) -> Result[int, DomainError]: ...

    async def tombstone_group(
        self,
        *,
        entity_type: str,
        group_id: str,
        deleted_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]: ...

    async def merge_groups(
        self,
        *,
        entity_type: str,
        source_group_id: str,
        target_group_id: str,
        merged_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]: ...

    async def reassign_external_id(
        self,
        *,
        entry_id: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]: ...


class EntitySyncRouteRepositoryPort(Protocol):
    """Port for declarative cross-app EntitySyncRoute propagation policies."""

    async def get_by_id(self, route_id: str) -> EntitySyncRoute | None: ...

    async def list_routes(
        self,
        *,
        entity_type: str | None = None,
        enabled_only: bool = False,
        limit: int = 200,
    ) -> Sequence[EntitySyncRoute]: ...

    async def list_routes_for_source(
        self,
        *,
        entity_type: str,
        source_connection_id: str,
    ) -> Sequence[EntitySyncRoute]: ...

    async def upsert_route(
        self, route: EntitySyncRoute
    ) -> Result[EntitySyncRoute, DomainError]: ...

    async def set_enabled(
        self,
        *,
        route_id: str,
        is_enabled: bool,
        updated_at_utc: datetime,
    ) -> Result[EntitySyncRoute, DomainError]: ...

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]: ...


__all__ = ["EntitySyncRouteRepositoryPort", "GlobalEntityMapRepositoryPort"]
