"""Co-located CQRS read queries for the OBIS Code Catalog."""

from __future__ import annotations

from dataclasses import dataclass

from energy.domain.models import (
    ObisCatalogErrorCode,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ObisCategory,
    ObisCodeDefinition,
    ObisExplanation,
)
from seedwork import DomainError, NotFoundError, OpsPage, Result


@dataclass(frozen=True)
class ListObisCodesQuery:
    query: str | None = None
    category: ObisCategory | None = None
    vendor_scope: str | None = None
    applicable_profile: str | None = None
    active_only: bool = False
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class GetObisCodeQuery:
    definition_id: str


@dataclass(frozen=True)
class ExplainObisCodeQuery:
    raw_obis_code: str
    vendor_scope: str | None = None


class ListObisCodesUseCase:
    """Paginated search over database-backed OBIS register definitions."""

    def __init__(self, *, repo: ObisCatalogRepositoryPort) -> None:
        self._repo = repo

    async def execute(
        self, query: ListObisCodesQuery
    ) -> Result[OpsPage[ObisCodeDefinition], DomainError]:
        page = await self._repo.list_definitions(
            query=query.query,
            category=query.category,
            vendor_scope=query.vendor_scope,
            applicable_profile=query.applicable_profile,
            active_only=query.active_only,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)


class GetObisCodeUseCase:
    """Retrieve a single OBIS register definition by ID."""

    def __init__(self, *, repo: ObisCatalogRepositoryPort) -> None:
        self._repo = repo

    async def execute(self, query: GetObisCodeQuery) -> Result[ObisCodeDefinition, DomainError]:
        clean_id = query.definition_id.strip()
        found = await self._repo.get_by_id(clean_id)
        if found is None:
            return Result.fail(
                NotFoundError(
                    code=ObisCatalogErrorCode.OBIS_CODE_NOT_FOUND.value,
                    message=f"OBIS code definition '{clean_id}' was not found.",
                    remediation_hint="Verify the definition ID from GET /api/v1/obis-codes.",
                )
            )
        return Result.ok(found)


class ExplainObisCodeUseCase:
    """Resolve any dash-colon or dotted OBIS code through the 3-tier catalog."""

    def __init__(self, *, provider: ObisCatalogProviderPort) -> None:
        self._provider = provider

    async def execute(self, query: ExplainObisCodeQuery) -> Result[ObisExplanation, DomainError]:
        return await self._provider.resolve(
            query.raw_obis_code,
            vendor_scope=query.vendor_scope,
        )


__all__ = [
    "ExplainObisCodeQuery",
    "ExplainObisCodeUseCase",
    "GetObisCodeQuery",
    "GetObisCodeUseCase",
    "ListObisCodesQuery",
    "ListObisCodesUseCase",
]
