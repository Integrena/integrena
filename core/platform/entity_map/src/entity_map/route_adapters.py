"""SQLAlchemy repository for cross-app EntitySyncRoute propagation policies."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import and_, delete, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError
from database.interceptors import intercept_db_errors
from entity_map._mappers import route_to_domain
from entity_map.domain import EntitySyncRoute, SyncDirection
from entity_map.models import EntitySyncRouteRecord
from entity_map.ports import EntitySyncRouteRepositoryPort
from seedwork import DomainError, NotFoundError, Result, ValidationError


class SqlAlchemyEntitySyncRouteRepository(EntitySyncRouteRepositoryPort):
    """PostgreSQL repository for EntitySyncRoute cross-app workflow propagation specs."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, route_id: str) -> EntitySyncRoute | None:
        stmt = select(EntitySyncRouteRecord).where(EntitySyncRouteRecord.id == route_id.strip())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else route_to_domain(record)

    async def list_routes(
        self,
        *,
        entity_type: str | None = None,
        enabled_only: bool = False,
        limit: int = 200,
    ) -> Sequence[EntitySyncRoute]:
        clamped = max(1, min(limit, 500))
        stmt = select(EntitySyncRouteRecord)
        if entity_type is not None and entity_type.strip():
            stmt = stmt.where(EntitySyncRouteRecord.entity_type == entity_type.strip().upper())
        if enabled_only:
            stmt = stmt.where(EntitySyncRouteRecord.is_enabled.is_(True))
        stmt = stmt.order_by(
            EntitySyncRouteRecord.entity_type.asc(), EntitySyncRouteRecord.name.asc()
        ).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [route_to_domain(row) for row in rows]

    async def list_routes_for_source(
        self,
        *,
        entity_type: str,
        source_connection_id: str,
    ) -> Sequence[EntitySyncRoute]:
        clean_conn = source_connection_id.strip()
        stmt = (
            select(EntitySyncRouteRecord)
            .where(
                EntitySyncRouteRecord.entity_type == entity_type.strip().upper(),
                EntitySyncRouteRecord.is_enabled.is_(True),
                or_(
                    EntitySyncRouteRecord.source_connection_id == clean_conn,
                    and_(
                        EntitySyncRouteRecord.sync_direction == SyncDirection.TWO_WAY.value,
                        EntitySyncRouteRecord.target_connection_id == clean_conn,
                    ),
                ),
            )
            .order_by(EntitySyncRouteRecord.name.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [route_to_domain(row) for row in rows]

    async def upsert_route(self, route: EntitySyncRoute) -> Result[EntitySyncRoute, DomainError]:
        stmt = pg_insert(EntitySyncRouteRecord).values(
            id=route.id,
            name=route.name,
            entity_type=route.entity_type,
            source_connection_id=route.source_connection_id,
            target_connection_id=route.target_connection_id,
            sync_direction=route.sync_direction.value,
            allowed_operations_json=[op.value for op in route.allowed_operations],
            synced_fields_json=list(route.synced_fields),
            field_owners_json=dict(route.field_owners),
            conflict_policy=route.conflict_policy.value,
            dispatch_mode=route.dispatch_mode.value,
            parent_entity_type=route.parent_entity_type,
            is_enabled=route.is_enabled,
            created_at_utc=route.created_at_utc,
            updated_at_utc=route.updated_at_utc,
        )
        excluded = stmt.excluded
        upsert_stmt = stmt.on_conflict_do_update(
            constraint="uq_entity_sync_routes_pair",
            set_={
                "name": excluded.name,
                "sync_direction": excluded.sync_direction,
                "allowed_operations_json": excluded.allowed_operations_json,
                "synced_fields_json": excluded.synced_fields_json,
                "field_owners_json": excluded.field_owners_json,
                "conflict_policy": excluded.conflict_policy,
                "dispatch_mode": excluded.dispatch_mode,
                "parent_entity_type": excluded.parent_entity_type,
                "is_enabled": excluded.is_enabled,
                "updated_at_utc": excluded.updated_at_utc,
            },
        ).returning(EntitySyncRouteRecord)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                saved = (await self._session.scalars(upsert_stmt)).one()
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="ENTITY_SYNC_ROUTE_PERSISTENCE_FAILED",
                    message=f"Failed to persist entity sync route '{route.name}': {exc}",
                    remediation_hint="Verify route fields satisfy schema constraints.",
                )
            )
        return Result.ok(route_to_domain(saved))

    async def set_enabled(
        self,
        *,
        route_id: str,
        is_enabled: bool,
        updated_at_utc: datetime,
    ) -> Result[EntitySyncRoute, DomainError]:
        stmt = (
            select(EntitySyncRouteRecord)
            .where(EntitySyncRouteRecord.id == route_id.strip())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="ENTITY_SYNC_ROUTE_NOT_FOUND",
                    message=f"EntitySyncRoute '{route_id}' does not exist.",
                    remediation_hint="Verify route_id via GET /api/v1/entity-sync-routes.",
                )
            )
        updated_res = route_to_domain(existing).with_enabled(
            is_enabled=is_enabled, updated_at_utc=updated_at_utc
        )
        if updated_res.is_err:
            return updated_res
        updated = updated_res.unwrap()
        async with self._session.begin_nested(), intercept_db_errors():
            existing.is_enabled = updated.is_enabled
            existing.updated_at_utc = updated.updated_at_utc
            await self._session.flush()
        return Result.ok(route_to_domain(existing))

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]:
        stmt = (
            delete(EntitySyncRouteRecord)
            .where(EntitySyncRouteRecord.id == route_id.strip())
            .returning(EntitySyncRouteRecord.id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            deleted = (await self._session.scalars(stmt)).one_or_none()
        return Result.ok(deleted is not None)


__all__ = ["SqlAlchemyEntitySyncRouteRepository"]
