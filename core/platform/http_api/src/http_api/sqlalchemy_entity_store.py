"""Metadata-driven SQLAlchemy Core entity query & orphan-check store (zero vertical code)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from sqlalchemy import ColumnElement, MetaData, asc, desc, exists, func, or_, select

from database import Base, SessionProviderPort, escape_ilike
from http_api.entity_ports import OrphanCheckItemDto
from runtime.entity_specs import (
    EntityFilterColumnSpec,
    EntitySortKeySpec,
    EntityTableSpec,
    FilterNormalization,
    OrphanCheckRule,
)
from seedwork import OpsPage

_MAX_ORPHAN_SAMPLE_KEYS = 25


def _normalize_filter_value(raw: str, mode: FilterNormalization) -> str:
    clean = raw.strip()
    if mode is FilterNormalization.UPPER:
        return clean.upper()
    if mode is FilterNormalization.LOWER:
        return clean.lower()
    return clean


def _build_order_by_clauses(
    metadata: MetaData,
    table_name: str,
    sort_keys: tuple[EntitySortKeySpec, ...],
) -> list[ColumnElement[object]]:
    table = metadata.tables[table_name]
    clauses: list[ColumnElement[object]] = []
    for sort_key in sort_keys:
        col = table.c[sort_key.column_name]
        expr: ColumnElement[object] = desc(col) if sort_key.descending else asc(col)
        if sort_key.nulls_last:
            expr = expr.nulls_last()
        clauses.append(expr)
    return clauses


def _build_extra_filter_predicate(
    *,
    metadata: MetaData,
    table_name: str,
    filter_spec: EntityFilterColumnSpec,
    raw_value: str,
) -> ColumnElement[bool]:
    table = metadata.tables[table_name]
    normalized = _normalize_filter_value(raw_value, filter_spec.normalize)
    if (
        filter_spec.related_table is not None
        and filter_spec.related_source_column is not None
        and filter_spec.related_join_column is not None
    ):
        related = metadata.tables[filter_spec.related_table]
        return exists(
            select(related.c[filter_spec.related_join_column]).where(
                related.c[filter_spec.related_join_column]
                == table.c[filter_spec.related_source_column],
                related.c[filter_spec.column_name] == normalized,
            )
        )
    return table.c[filter_spec.column_name] == normalized


def _build_list_predicates(
    *,
    metadata: MetaData,
    table_name: str,
    spec: EntityTableSpec,
    query: str | None,
    connection_id: str | None,
    status: str | None,
    extra_filters: Mapping[str, str],
) -> list[ColumnElement[bool]]:
    table = metadata.tables[table_name]
    predicates: list[ColumnElement[bool]] = []
    for col_name, expected in spec.default_filters:
        col = table.c[col_name]
        if isinstance(expected, bool):
            predicates.append(col.is_(expected))
        else:
            predicates.append(col == expected)

    if connection_id and connection_id.strip() and spec.connection_id_column is not None:
        predicates.append(table.c[spec.connection_id_column] == connection_id.strip())

    clean_status = status.strip() if status and status.strip() else None
    if clean_status is not None and spec.status_column is not None:
        predicates.append(
            table.c[spec.status_column]
            == _normalize_filter_value(clean_status, spec.status_normalize)
        )

    for filter_spec in spec.extra_filters:
        raw_val = extra_filters.get(filter_spec.param_name)
        if (raw_val is None or not raw_val.strip()) and filter_spec.fallback_to_status:
            raw_val = clean_status
        if raw_val is not None and raw_val.strip():
            predicates.append(
                _build_extra_filter_predicate(
                    metadata=metadata,
                    table_name=table_name,
                    filter_spec=filter_spec,
                    raw_value=raw_val,
                )
            )

    if query and query.strip() and spec.search_columns:
        pattern = escape_ilike(query.strip())
        predicates.append(
            or_(
                *(table.c[col_name].ilike(pattern, escape="\\") for col_name in spec.search_columns)
            )
        )
    return predicates


class GenericEntityStorePort(Protocol):
    """Industry-agnostic persistence port driving PlatformEntityCatalogService."""

    async def count_entities(self, specs: Sequence[EntityTableSpec]) -> Mapping[str, int]: ...

    async def list_rows(
        self,
        spec: EntityTableSpec,
        *,
        query: str | None,
        connection_id: str | None,
        status: str | None,
        extra_filters: Mapping[str, str],
        limit: int,
        offset: int,
    ) -> OpsPage[Mapping[str, object]]: ...

    async def get_row_by_id(
        self,
        spec: EntityTableSpec,
        *,
        record_id: str,
    ) -> Mapping[str, object] | None: ...

    async def run_orphan_checks(
        self,
        rules: Sequence[OrphanCheckRule],
    ) -> tuple[OrphanCheckItemDto, ...]: ...


class SqlAlchemyGenericEntityStore(GenericEntityStorePort):
    """Generic SQLAlchemy Core adapter querying any module table from ``EntityTableSpec``."""

    def __init__(
        self,
        *,
        db_provider: SessionProviderPort,
        metadata: MetaData | None = None,
    ) -> None:
        self._db_provider = db_provider
        self._metadata = metadata if metadata is not None else Base.metadata

    def _ensure_table(self, table_name: str) -> None:
        if table_name not in self._metadata.tables:
            raise LookupError(
                f"SQLAlchemy metadata does not contain table '{table_name}'. "
                "Ensure the module's tables_loader was invoked before querying."
            )

    async def count_entities(self, specs: Sequence[EntityTableSpec]) -> Mapping[str, int]:
        if not specs:
            return {}
        subqueries = []
        for spec in specs:
            if spec.table_name is not None:
                self._ensure_table(spec.table_name)
                table = self._metadata.tables[spec.table_name]
                subqueries.append(
                    select(func.count(table.c[spec.id_column]))
                    .scalar_subquery()
                    .label(spec.entity_key)
                )
            elif spec.count_sum_table is not None and spec.count_sum_column is not None:
                self._ensure_table(spec.count_sum_table)
                sum_table = self._metadata.tables[spec.count_sum_table]
                stmt = select(func.coalesce(func.sum(sum_table.c[spec.count_sum_column]), 0))
                if spec.count_sum_not_null_column is not None:
                    stmt = stmt.where(sum_table.c[spec.count_sum_not_null_column].is_not(None))
                subqueries.append(stmt.scalar_subquery().label(spec.entity_key))
        if not subqueries:
            return {}
        async with self._db_provider.read_only_snapshot_session() as session:
            row = (await session.execute(select(*subqueries))).mappings().one()
            return {str(key): int(val) for key, val in row.items()}

    async def list_rows(
        self,
        spec: EntityTableSpec,
        *,
        query: str | None,
        connection_id: str | None,
        status: str | None,
        extra_filters: Mapping[str, str],
        limit: int,
        offset: int,
    ) -> OpsPage[Mapping[str, object]]:
        if spec.table_name is None:
            return OpsPage(items=(), total_count=0)
        self._ensure_table(spec.table_name)
        table = self._metadata.tables[spec.table_name]
        predicates = _build_list_predicates(
            metadata=self._metadata,
            table_name=spec.table_name,
            spec=spec,
            query=query,
            connection_id=connection_id,
            status=status,
            extra_filters=extra_filters,
        )
        order_clauses = _build_order_by_clauses(self._metadata, spec.table_name, spec.order_by)
        list_stmt = (
            select(table).where(*predicates).order_by(*order_clauses).offset(offset).limit(limit)
        )
        count_stmt = select(func.count(table.c[spec.id_column])).where(*predicates)
        async with self._db_provider.read_only_snapshot_session() as session:
            raw_rows = (await session.execute(list_stmt)).mappings().all()
            total = int((await session.execute(count_stmt)).scalar_one())
            items: tuple[Mapping[str, object], ...] = tuple(dict(r) for r in raw_rows)
            return OpsPage(items=items, total_count=total)

    async def get_row_by_id(
        self,
        spec: EntityTableSpec,
        *,
        record_id: str,
    ) -> Mapping[str, object] | None:
        clean = record_id.strip()
        if not clean or spec.table_name is None:
            return None
        self._ensure_table(spec.table_name)
        table = self._metadata.tables[spec.table_name]
        id_col = table.c[spec.id_column]
        pk_col = table.c[spec.primary_key]
        predicate: ColumnElement[bool] = (
            id_col == clean
            if spec.id_column == spec.primary_key
            else or_(id_col == clean, pk_col == clean)
        )
        order_spec = spec.detail_order_by if spec.detail_order_by else spec.order_by
        order_clauses = _build_order_by_clauses(self._metadata, spec.table_name, order_spec)
        stmt = select(table).where(predicate).order_by(*order_clauses).limit(1)
        async with self._db_provider.read_only_snapshot_session() as session:
            row = (await session.execute(stmt)).mappings().one_or_none()
            return dict(row) if row is not None else None

    async def run_orphan_checks(
        self,
        rules: Sequence[OrphanCheckRule],
    ) -> tuple[OrphanCheckItemDto, ...]:
        if not rules:
            return ()
        results: list[OrphanCheckItemDto] = []
        async with self._db_provider.read_only_snapshot_session() as session:
            for rule in rules:
                self._ensure_table(rule.source_table)
                self._ensure_table(rule.target_table)
                src = self._metadata.tables[rule.source_table]
                tgt = self._metadata.tables[rule.target_table]
                key_col = src.c[rule.source_key_column]
                predicates: list[ColumnElement[bool]] = []
                for pred in rule.source_predicates:
                    col = src.c[pred.column_name]
                    if pred.is_not_null:
                        predicates.append(col.is_not(None))
                    if pred.equals is not None:
                        if isinstance(pred.equals, bool):
                            predicates.append(col.is_(pred.equals))
                        else:
                            predicates.append(col == pred.equals)
                    if pred.in_values:
                        predicates.append(col.in_(pred.in_values))
                predicates.append(
                    ~exists().where(tgt.c[rule.target_key_column] == src.c[rule.source_fk_column])
                )
                count_stmt = select(func.count(key_col)).where(*predicates)
                orphan_count = int((await session.execute(count_stmt)).scalar_one())
                samples: tuple[str, ...] = ()
                if orphan_count > 0:
                    sample_stmt = (
                        select(key_col)
                        .where(*predicates)
                        .order_by(asc(key_col))
                        .limit(_MAX_ORPHAN_SAMPLE_KEYS)
                    )
                    samples = tuple(
                        str(val)
                        for val in (await session.execute(sample_stmt)).scalars().all()
                        if val
                    )
                results.append(
                    OrphanCheckItemDto(
                        check_key=rule.check_key,
                        label=rule.label,
                        source_entity_key=rule.source_entity_key,
                        target_entity_key=rule.target_entity_key,
                        orphan_count=orphan_count,
                        sample_keys=samples,
                    )
                )
        return tuple(results)


__all__ = [
    "GenericEntityStorePort",
    "SqlAlchemyGenericEntityStore",
]
