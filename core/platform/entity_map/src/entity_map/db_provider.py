"""Session-per-operation DatabaseProvider adapters for GEM and EntitySyncRoute repositories."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort, run_db_read, run_db_write_result
from entity_map.adapters import SqlAlchemyGlobalEntityMapRepository
from entity_map.domain import EntitySyncRoute, GemSyncStatus, GlobalEntityMapEntry
from entity_map.ports import EntitySyncRouteRepositoryPort, GlobalEntityMapRepositoryPort
from entity_map.route_adapters import SqlAlchemyEntitySyncRouteRepository
from seedwork import DomainError, Result


class DatabaseProviderGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """Session-per-operation GlobalEntityMapRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def resolve_by_external(
        self,
        *,
        connection_id: str,
        external_entity: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).resolve_by_external(
                connection_id=connection_id,
                external_entity=external_entity,
                external_id=external_id,
            ),
        )

    async def resolve_by_system_external(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).resolve_by_system_external(
                entity_type=entity_type,
                external_system=external_system,
                external_id=external_id,
            ),
        )

    async def find_by_natural_key(
        self,
        *,
        entity_type: str,
        natural_key: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).find_by_natural_key(
                entity_type=entity_type,
                natural_key=natural_key,
            ),
        )

    async def list_by_group(
        self,
        *,
        entity_type: str,
        group_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_by_group(
                entity_type=entity_type,
                group_id=group_id,
            ),
        )

    async def list_by_group_for_connection(
        self,
        *,
        entity_type: str,
        group_id: str,
        connection_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_by_group_for_connection(
                entity_type=entity_type,
                group_id=group_id,
                connection_id=connection_id,
            ),
        )

    async def list_by_groups_for_connection(
        self,
        *,
        entity_type: str,
        group_ids: Sequence[str],
        connection_id: str,
    ) -> Mapping[str, Sequence[GlobalEntityMapEntry]]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_by_groups_for_connection(
                entity_type=entity_type,
                group_ids=group_ids,
                connection_id=connection_id,
            ),
        )

    async def list_for_canonical_row(
        self,
        *,
        entity_type: str,
        canonical_row_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_for_canonical_row(
                entity_type=entity_type,
                canonical_row_id=canonical_row_id,
            ),
        )

    async def list_by_sync_status(
        self,
        *,
        sync_statuses: Sequence[GemSyncStatus],
        entity_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_by_sync_status(
                sync_statuses=sync_statuses,
                entity_type=entity_type,
                limit=limit,
            ),
        )

    async def search(
        self,
        *,
        query: str,
        entity_type: str | None = None,
        limit: int = 50,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).search(
                query=query,
                entity_type=entity_type,
                limit=limit,
            ),
        )

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyGlobalEntityMapRepository(s).upsert(entry)
        )

    async def upsert_batch(
        self, entries: Sequence[GlobalEntityMapEntry]
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyGlobalEntityMapRepository(s).upsert_batch(entries)
        )

    async def tombstone_group(
        self,
        *,
        entity_type: str,
        group_id: str,
        deleted_at_utc: datetime,
        trace_id: str | None = None,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).tombstone_group(
                entity_type=entity_type,
                group_id=group_id,
                deleted_at_utc=deleted_at_utc,
                trace_id=trace_id,
            ),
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
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).merge_groups(
                entity_type=entity_type,
                source_group_id=source_group_id,
                target_group_id=target_group_id,
                merged_at_utc=merged_at_utc,
                trace_id=trace_id,
            ),
        )

    async def reassign_external_id(
        self,
        *,
        entry_id: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).reassign_external_id(
                entry_id=entry_id,
                new_external_id=new_external_id,
                updated_at_utc=updated_at_utc,
            ),
        )


class DatabaseProviderEntitySyncRouteRepository(EntitySyncRouteRepositoryPort):
    """Session-per-operation EntitySyncRouteRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, route_id: str) -> EntitySyncRoute | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyEntitySyncRouteRepository(s).get_by_id(route_id),
        )

    async def list_routes(
        self,
        *,
        entity_type: str | None = None,
        enabled_only: bool = False,
        limit: int = 200,
    ) -> Sequence[EntitySyncRoute]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyEntitySyncRouteRepository(s).list_routes(
                entity_type=entity_type,
                enabled_only=enabled_only,
                limit=limit,
            ),
        )

    async def list_routes_for_source(
        self,
        *,
        entity_type: str,
        source_connection_id: str,
    ) -> Sequence[EntitySyncRoute]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyEntitySyncRouteRepository(s).list_routes_for_source(
                entity_type=entity_type,
                source_connection_id=source_connection_id,
            ),
        )

    async def upsert_route(self, route: EntitySyncRoute) -> Result[EntitySyncRoute, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyEntitySyncRouteRepository(s).upsert_route(route),
        )

    async def set_enabled(
        self,
        *,
        route_id: str,
        is_enabled: bool,
        updated_at_utc: datetime,
    ) -> Result[EntitySyncRoute, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyEntitySyncRouteRepository(s).set_enabled(
                route_id=route_id,
                is_enabled=is_enabled,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyEntitySyncRouteRepository(s).delete_route(route_id),
        )


__all__ = [
    "DatabaseProviderEntitySyncRouteRepository",
    "DatabaseProviderGlobalEntityMapRepository",
]
