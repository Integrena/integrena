"""Repository and TTL-cached runtime provider ports for the OBIS Code Catalog."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from energy.domain.models.obis_catalog import (
    ObisCategory,
    ObisCodeDefinition,
    ObisExplanation,
)
from seedwork import DomainError, OpsPage, Result


class ObisCatalogRepositoryPort(Protocol):
    """Persistence port for DB-backed ``obis_code_definitions`` CRUD & bulk import."""

    async def get_by_id(self, definition_id: str) -> ObisCodeDefinition | None: ...

    async def get_by_code(
        self,
        *,
        obis_code_canonical: str,
        vendor_scope: str | None = None,
    ) -> ObisCodeDefinition | None: ...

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
    ) -> OpsPage[ObisCodeDefinition]: ...

    async def list_all_active(self) -> tuple[ObisCodeDefinition, ...]: ...

    async def create(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]: ...

    async def update(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]: ...

    async def delete_custom(self, definition_id: str) -> Result[bool, DomainError]: ...

    async def upsert_many(
        self, definitions: Sequence[ObisCodeDefinition]
    ) -> Result[tuple[int, int], DomainError]: ...


class ObisCatalogProviderPort(Protocol):
    """Runtime TTL-cached OBIS lookup port used by mappers, profile reads, and UI."""

    async def resolve(
        self,
        raw_obis: str,
        *,
        vendor_scope: str | None = None,
    ) -> Result[ObisExplanation, DomainError]: ...

    async def is_diagnostic_sentinel(
        self,
        raw_obis: str,
        *,
        vendor_scope: str | None = None,
    ) -> bool: ...

    def invalidate_cache(self) -> None: ...


__all__ = [
    "ObisCatalogProviderPort",
    "ObisCatalogRepositoryPort",
]
