"""SQLAlchemy Data Mapper repository for the OBIS Code Catalog (zero N+1 bulk upsert)."""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import ColumnElement, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database import escape_ilike
from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy.data.repositories._obis_mapper import (
    obis_definition_to_domain,
    obis_definition_to_record,
    obis_definition_values,
)
from energy.data.tables import ObisCodeDefinitionRecord
from energy.domain.models import (
    STANDARD_VENDOR_SCOPE_LABEL,
    ObisCatalogErrorCode,
    ObisCatalogRepositoryPort,
    ObisCategory,
    ObisCodeDefinition,
)
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    OpsPage,
    Result,
    ValidationError,
)

_UPSERT_UPDATE_COLUMNS: tuple[str, ...] = (
    "display_name",
    "plain_english_description",
    "category",
    "reading_kind",
    "unit",
    "unit_label",
    "tariff_tier",
    "applicable_profiles",
    "is_diagnostic_sentinel",
    "is_active",
    "updated_by",
    "updated_at_utc",
)


class SqlAlchemyObisCatalogRepository(ObisCatalogRepositoryPort):
    """Session-scoped PostgreSQL 16 repository for ``obis_code_definitions``."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, definition_id: str) -> ObisCodeDefinition | None:
        clean_id = definition_id.strip()
        if not clean_id:
            return None
        row = (
            await self._session.execute(
                select(ObisCodeDefinitionRecord).where(ObisCodeDefinitionRecord.id == clean_id)
            )
        ).scalar_one_or_none()
        return obis_definition_to_domain(row) if row is not None else None

    async def get_by_code(
        self,
        *,
        obis_code_canonical: str,
        vendor_scope: str | None = None,
    ) -> ObisCodeDefinition | None:
        stmt = select(ObisCodeDefinitionRecord).where(
            ObisCodeDefinitionRecord.obis_code_canonical == obis_code_canonical.strip()
        )
        if vendor_scope is None:
            stmt = stmt.where(ObisCodeDefinitionRecord.vendor_scope.is_(None))
        else:
            stmt = stmt.where(ObisCodeDefinitionRecord.vendor_scope == vendor_scope.strip().lower())
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return obis_definition_to_domain(row) if row is not None else None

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
        conditions: list[ColumnElement[bool]] = []
        if active_only:
            conditions.append(ObisCodeDefinitionRecord.is_active.is_(True))
        if category is not None:
            conditions.append(ObisCodeDefinitionRecord.category == category.value)
        if vendor_scope is not None:
            clean_vendor = vendor_scope.strip().lower()
            if clean_vendor == STANDARD_VENDOR_SCOPE_LABEL:
                conditions.append(ObisCodeDefinitionRecord.vendor_scope.is_(None))
            elif clean_vendor:
                conditions.append(ObisCodeDefinitionRecord.vendor_scope == clean_vendor)
        if applicable_profile is not None and applicable_profile.strip():
            conditions.append(
                ObisCodeDefinitionRecord.applicable_profiles.contains(
                    [applicable_profile.strip().upper()]
                )
            )
        if query is not None and query.strip():
            pattern = escape_ilike(query.strip())
            conditions.append(
                or_(
                    ObisCodeDefinitionRecord.obis_code_dotted.ilike(pattern, escape="\\"),
                    ObisCodeDefinitionRecord.obis_code_canonical.ilike(pattern, escape="\\"),
                    ObisCodeDefinitionRecord.display_name.ilike(pattern, escape="\\"),
                    ObisCodeDefinitionRecord.plain_english_description.ilike(pattern, escape="\\"),
                )
            )

        count_stmt = select(func.count()).select_from(ObisCodeDefinitionRecord)
        rows_stmt = (
            select(ObisCodeDefinitionRecord)
            .order_by(
                ObisCodeDefinitionRecord.category.asc(),
                ObisCodeDefinitionRecord.obis_code_dotted.asc(),
                ObisCodeDefinitionRecord.vendor_scope.asc().nullsfirst(),
            )
            .limit(max(1, min(limit, 200)))
            .offset(max(0, offset))
        )
        for cond in conditions:
            count_stmt = count_stmt.where(cond)
            rows_stmt = rows_stmt.where(cond)

        total = int((await self._session.execute(count_stmt)).scalar_one())
        rows = (await self._session.execute(rows_stmt)).scalars().all()
        return OpsPage(
            items=tuple(obis_definition_to_domain(row) for row in rows),
            total_count=total,
        )

    async def list_all_active(self) -> tuple[ObisCodeDefinition, ...]:
        stmt = (
            select(ObisCodeDefinitionRecord)
            .where(ObisCodeDefinitionRecord.is_active.is_(True))
            .order_by(
                ObisCodeDefinitionRecord.obis_code_canonical.asc(),
                ObisCodeDefinitionRecord.vendor_scope.asc().nullsfirst(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(obis_definition_to_domain(row) for row in rows)

    async def create(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                record = obis_definition_to_record(definition)
                self._session.add(record)
                await self._session.flush()
                return Result.ok(obis_definition_to_domain(record))
        except DuplicateEntityError:
            scope_desc = definition.vendor_scope or STANDARD_VENDOR_SCOPE_LABEL
            return Result.fail(
                ConflictError(
                    code=ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value,
                    message=(
                        f"OBIS code '{definition.obis_code_dotted}' already exists "
                        f"for scope '{scope_desc}'."
                    ),
                    remediation_hint=(
                        "Update the existing OBIS code definition or specify a distinct vendor_scope."
                    ),
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message=f"OBIS code definition violated database constraints: {exc}",
                    remediation_hint="Verify category, unit, display_name, and tariff_tier.",
                )
            )

    async def update(
        self, definition: ObisCodeDefinition
    ) -> Result[ObisCodeDefinition, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(ObisCodeDefinitionRecord)
                        .where(ObisCodeDefinitionRecord.id == definition.id)
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.fail(
                        NotFoundError(
                            code=ObisCatalogErrorCode.OBIS_CODE_NOT_FOUND.value,
                            message=f"OBIS code definition '{definition.id}' was not found.",
                            remediation_hint="Verify the definition ID from GET /api/v1/obis-codes.",
                        )
                    )
                existing.display_name = definition.display_name
                existing.plain_english_description = definition.plain_english_description
                existing.category = definition.category.value
                existing.reading_kind = definition.reading_kind
                existing.unit = definition.unit
                existing.unit_label = definition.unit_label
                existing.tariff_tier = definition.tariff_tier
                existing.applicable_profiles = list(definition.applicable_profiles)
                existing.is_diagnostic_sentinel = definition.is_diagnostic_sentinel
                existing.is_active = definition.is_active
                existing.updated_by = definition.updated_by
                existing.updated_at_utc = definition.updated_at_utc
                await self._session.flush()
                return Result.ok(obis_definition_to_domain(existing))
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message=f"Could not update OBIS code definition '{definition.id}': {exc}",
                    remediation_hint="Verify updated field values and retry.",
                )
            )

    async def delete_custom(self, definition_id: str) -> Result[bool, DomainError]:
        clean_id = definition_id.strip()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(ObisCodeDefinitionRecord)
                        .where(ObisCodeDefinitionRecord.id == clean_id)
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                if existing.is_builtin:
                    return Result.fail(
                        ConflictError(
                            code=ObisCatalogErrorCode.OBIS_BUILTIN_DELETE_FORBIDDEN.value,
                            message=(
                                f"Built-in OBIS code '{existing.obis_code_dotted}' cannot be hard-deleted."
                            ),
                            remediation_hint=(
                                "Disable the built-in definition with PUT /api/v1/obis-codes/{id} "
                                "setting is_active=false instead."
                            ),
                        )
                    )
                await self._session.delete(existing)
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(
                ConflictError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message=f"Could not delete OBIS code definition '{clean_id}': {exc}",
                    remediation_hint="Retry deleting the custom OBIS code definition.",
                )
            )

    async def upsert_many(
        self, definitions: Sequence[ObisCodeDefinition]
    ) -> Result[tuple[int, int], DomainError]:
        """Bulk upsert OBIS definitions in O(1) SQL round-trips (1 SELECT + 1 multi-row INSERT)."""
        if not definitions:
            return Result.ok((0, 0))
        deduped: dict[tuple[str, str | None], ObisCodeDefinition] = {
            (item.obis_code_canonical, item.vendor_scope): item for item in definitions
        }
        canonical_codes = sorted({key[0] for key in deduped})
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing_rows = (
                    await self._session.execute(
                        select(
                            ObisCodeDefinitionRecord.obis_code_canonical,
                            ObisCodeDefinitionRecord.vendor_scope,
                        ).where(ObisCodeDefinitionRecord.obis_code_canonical.in_(canonical_codes))
                    )
                ).all()
                existing_keys: set[tuple[str, str | None]] = {
                    (str(row[0]), str(row[1]) if row[1] is not None else None)
                    for row in existing_rows
                }
                updated_count = sum(1 for key in deduped if key in existing_keys)
                created_count = len(deduped) - updated_count

                values = [obis_definition_values(item) for item in deduped.values()]
                stmt = pg_insert(ObisCodeDefinitionRecord).values(values)
                stmt = stmt.on_conflict_do_update(
                    constraint="uq_obis_code_scope",
                    set_={col: stmt.excluded[col] for col in _UPSERT_UPDATE_COLUMNS},
                )
                await self._session.execute(stmt)
                await self._session.flush()
            return Result.ok((created_count, updated_count))
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message=f"Bulk OBIS import failed database validation: {exc}",
                    remediation_hint="Verify all imported rows satisfy catalog constraints.",
                )
            )


__all__ = [
    "SqlAlchemyObisCatalogRepository",
    "obis_definition_to_domain",
    "obis_definition_to_record",
]
