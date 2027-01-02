"""Shared typed in-memory fakes for OBIS Code Catalog unit tests (zero mocks)."""

from __future__ import annotations

from collections.abc import Sequence

from energy.domain.models import (
    STANDARD_VENDOR_SCOPE_LABEL,
    ObisCatalogErrorCode,
    ObisCatalogRepositoryPort,
    ObisCategory,
    ObisCodeDefinition,
)
from seedwork import ConflictError, DomainError, NotFoundError, OpsPage, Result


class InMemoryObisCatalogRepo(ObisCatalogRepositoryPort):
    """Deterministic in-memory OBIS catalog repository fake implementing the exact domain port."""

    def __init__(self, initial: Sequence[ObisCodeDefinition] = ()) -> None:
        self.items: dict[str, ObisCodeDefinition] = {d.id: d for d in initial}
        self.list_active_calls: int = 0

    async def get_by_id(self, definition_id: str) -> ObisCodeDefinition | None:
        return self.items.get(definition_id.strip())

    async def get_by_code(
        self,
        *,
        obis_code_canonical: str,
        vendor_scope: str | None = None,
    ) -> ObisCodeDefinition | None:
        scope = vendor_scope.strip().lower() if vendor_scope else None
        return next(
            (
                d
                for d in self.items.values()
                if d.obis_code_canonical == obis_code_canonical and d.vendor_scope == scope
            ),
            None,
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
        rows = list(self.items.values())
        if active_only:
            rows = [r for r in rows if r.is_active]
        if category is not None:
            rows = [r for r in rows if r.category is category]
        if vendor_scope is not None:
            clean = vendor_scope.strip().lower()
            rows = [
                r
                for r in rows
                if (
                    r.vendor_scope is None
                    if clean == STANDARD_VENDOR_SCOPE_LABEL
                    else r.vendor_scope == clean
                )
            ]
        if applicable_profile:
            prof = applicable_profile.strip().upper()
            rows = [r for r in rows if prof in r.applicable_profiles]
        if query and query.strip():
            needle = query.strip().lower()
            rows = [
                r
                for r in rows
                if needle in r.obis_code_dotted.lower()
                or needle in r.obis_code_canonical.lower()
                or needle in r.display_name.lower()
                or needle in r.plain_english_description.lower()
            ]
        rows.sort(key=lambda r: (r.category.value, r.obis_code_dotted, r.vendor_scope or ""))
        return OpsPage(items=tuple(rows[offset : offset + limit]), total_count=len(rows))

    async def list_all_active(self) -> tuple[ObisCodeDefinition, ...]:
        self.list_active_calls += 1
        return tuple(d for d in self.items.values() if d.is_active)

    async def create(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]:
        existing = await self.get_by_code(
            obis_code_canonical=definition.obis_code_canonical,
            vendor_scope=definition.vendor_scope,
        )
        if existing is not None:
            return Result.fail(
                ConflictError(
                    code=ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value,
                    message="Duplicate OBIS code",
                )
            )
        self.items[definition.id] = definition
        return Result.ok(definition)

    async def update(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]:
        if definition.id not in self.items:
            return Result.fail(
                NotFoundError(
                    code=ObisCatalogErrorCode.OBIS_CODE_NOT_FOUND.value, message="Not found"
                )
            )
        self.items[definition.id] = definition
        return Result.ok(definition)

    async def delete_custom(self, definition_id: str) -> Result[bool, DomainError]:
        existing = self.items.get(definition_id)
        if existing is None:
            return Result.ok(False)
        if existing.is_builtin:
            return Result.fail(
                ConflictError(
                    code=ObisCatalogErrorCode.OBIS_BUILTIN_DELETE_FORBIDDEN.value,
                    message="Built-in cannot be deleted",
                )
            )
        del self.items[definition_id]
        return Result.ok(True)

    async def upsert_many(
        self, definitions: Sequence[ObisCodeDefinition]
    ) -> Result[tuple[int, int], DomainError]:
        created = 0
        updated = 0
        for item in definitions:
            existing = await self.get_by_code(
                obis_code_canonical=item.obis_code_canonical,
                vendor_scope=item.vendor_scope,
            )
            if existing is None:
                self.items[item.id] = item
                created += 1
            else:
                self.items[existing.id] = item
                updated += 1
        return Result.ok((created, updated))


__all__ = ["InMemoryObisCatalogRepo"]
