"""Session-per-operation DatabaseProvider adapter for the OBIS Code Catalog repository."""

from __future__ import annotations

from collections.abc import Sequence

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.obis_catalog_repository import SqlAlchemyObisCatalogRepository
from energy.domain.models import (
    ObisCatalogRepositoryPort,
    ObisCategory,
    ObisCodeDefinition,
)
from seedwork import DomainError, OpsPage, Result


class DatabaseProviderObisCatalogRepository(ObisCatalogRepositoryPort):
    """Session-per-operation ObisCatalogRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, definition_id: str) -> ObisCodeDefinition | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).get_by_id(definition_id),
        )

    async def get_by_code(
        self,
        *,
        obis_code_canonical: str,
        vendor_scope: str | None = None,
    ) -> ObisCodeDefinition | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).get_by_code(
                obis_code_canonical=obis_code_canonical,
                vendor_scope=vendor_scope,
            ),
        )

    async def list_definitions(
        self,
        *,
        query: str | None = None,
        category: ObisCategory | None = None,
        vendor_scope: str | None = None,
        applicable_profile: str | None = None,
        active_only: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ObisCodeDefinition]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).list_definitions(
                query=query,
                category=category,
                vendor_scope=vendor_scope,
                applicable_profile=applicable_profile,
                active_only=active_only,
                limit=limit,
                offset=offset,
            ),
        )

    async def list_all_active(self) -> tuple[ObisCodeDefinition, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).list_all_active(),
        )

    async def create(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).create(definition),
        )

    async def update(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).update(definition),
        )

    async def delete_custom(self, definition_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).delete_custom(definition_id),
        )

    async def upsert_many(
        self, definitions: Sequence[ObisCodeDefinition]
    ) -> Result[tuple[int, int], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyObisCatalogRepository(s).upsert_many(definitions),
        )


__all__ = ["DatabaseProviderObisCatalogRepository"]
