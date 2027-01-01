"""PostgreSQL-parity in-memory EntitySyncRoute and GEM repositories for pure unit testing."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime

from entity_map._in_memory_gem import InMemoryGlobalEntityMapRepository
from entity_map.domain import EntitySyncRoute, SyncDirection
from entity_map.ports import EntitySyncRouteRepositoryPort
from seedwork import DomainError, NotFoundError, Result


class InMemoryEntitySyncRouteRepository(EntitySyncRouteRepositoryPort):
    """In-memory implementation of EntitySyncRouteRepositoryPort."""

    def __init__(self, routes: Sequence[EntitySyncRoute] = ()) -> None:
        self._by_id: dict[str, EntitySyncRoute] = {r.id: r for r in routes}

    async def get_by_id(self, route_id: str) -> EntitySyncRoute | None:
        return self._by_id.get(route_id.strip())

    async def list_routes(
        self,
        *,
        entity_type: str | None = None,
        enabled_only: bool = False,
        limit: int = 200,
    ) -> Sequence[EntitySyncRoute]:
        et = entity_type.strip().upper() if entity_type and entity_type.strip() else None
        rows = [
            r
            for r in self._by_id.values()
            if (et is None or r.entity_type == et) and (not enabled_only or r.is_enabled)
        ]
        rows.sort(key=lambda r: (r.entity_type, r.name))
        return rows[: max(1, min(limit, 500))]

    async def list_routes_for_source(
        self, *, entity_type: str, source_connection_id: str
    ) -> Sequence[EntitySyncRoute]:
        et, src = entity_type.strip().upper(), source_connection_id.strip()
        rows = [
            r
            for r in self._by_id.values()
            if r.entity_type == et
            and r.is_enabled
            and (
                r.source_connection_id == src
                or (r.sync_direction is SyncDirection.TWO_WAY and r.target_connection_id == src)
            )
        ]
        rows.sort(key=lambda r: r.name)
        return rows

    async def upsert_route(self, route: EntitySyncRoute) -> Result[EntitySyncRoute, DomainError]:
        for existing in list(self._by_id.values()):
            if (
                existing.entity_type == route.entity_type
                and existing.source_connection_id == route.source_connection_id
                and existing.target_connection_id == route.target_connection_id
            ):
                updated = replace(route, id=existing.id, created_at_utc=existing.created_at_utc)
                self._by_id[existing.id] = updated
                return Result.ok(updated)
        self._by_id[route.id] = route
        return Result.ok(route)

    async def set_enabled(
        self, *, route_id: str, is_enabled: bool, updated_at_utc: datetime
    ) -> Result[EntitySyncRoute, DomainError]:
        existing = self._by_id.get(route_id.strip())
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="ENTITY_SYNC_ROUTE_NOT_FOUND",
                    message=f"EntitySyncRoute '{route_id}' does not exist.",
                    remediation_hint="Verify route_id.",
                )
            )
        updated_res = existing.with_enabled(is_enabled=is_enabled, updated_at_utc=updated_at_utc)
        if updated_res.is_err:
            return updated_res
        updated = updated_res.unwrap()
        self._by_id[existing.id] = updated
        return Result.ok(updated)

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._by_id.pop(route_id.strip(), None) is not None)


__all__ = ["InMemoryEntitySyncRouteRepository", "InMemoryGlobalEntityMapRepository"]
