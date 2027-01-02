"""Metadata-driven in-memory GenericEntityStorePort adapter over InMemoryEnergyOpsStore."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import fields, is_dataclass
from enum import StrEnum

from http_api import GenericEntityStorePort, OrphanCheckItemDto
from runtime.entity_specs import (
    EntityFilterColumnSpec,
    EntityTableSpec,
    FilterNormalization,
    OrphanCheckRule,
    OrphanFilterPredicate,
)
from seedwork import OpsPage, unfreeze_json_mapping

from ._energy_store import InMemoryEnergyOpsStore


def _record_to_row(record: object) -> dict[str, object]:
    if not is_dataclass(record) or isinstance(record, type):
        return {}
    normalized: dict[str, object] = {}
    for field_info in fields(record):
        val = getattr(record, field_info.name)
        if isinstance(val, StrEnum):
            normalized[field_info.name] = val.value
        elif isinstance(val, Mapping):
            normalized[field_info.name] = unfreeze_json_mapping(val)
        else:
            normalized[field_info.name] = val
    return normalized


def _normalize_value(raw: str, mode: FilterNormalization) -> str:
    clean = raw.strip()
    if mode is FilterNormalization.UPPER:
        return clean.upper()
    if mode is FilterNormalization.LOWER:
        return clean.lower()
    return clean


def _matches_orphan_predicate(row: Mapping[str, object], pred: OrphanFilterPredicate) -> bool:
    val = row.get(pred.column_name)
    if pred.is_not_null and val is None:
        return False
    if pred.equals is not None and val != pred.equals:
        return False
    return not (pred.in_values and str(val) not in pred.in_values)


class InMemoryEnergyGenericEntityStore(GenericEntityStorePort):
    """Pure metadata-driven in-memory GenericEntityStorePort executing EntityTableSpec rules."""

    def __init__(self, ops_store: InMemoryEnergyOpsStore) -> None:
        self._ops = ops_store

    def _table_rows(self, table_name: str | None) -> list[dict[str, object]]:
        if table_name is None:
            return []
        collections: dict[str, Sequence[object]] = {
            "consumers": tuple(self._ops.consumers.values()),
            "premises": tuple(self._ops.premises.values()),
            "service_points": tuple(self._ops.service_points.values()),
            "meter_assets": tuple(self._ops.meters.values()),
            "meter_hes_bindings": tuple(self._ops.hes_bindings.values()),
            "grid_topology": tuple(self._ops.grid_topology.values()),
            "service_orders": tuple(self._ops.service_orders.values()),
            "work_orders": tuple(self._ops.work_orders.values()),
            "meter_events": tuple(self._ops.meter_events.values()),
            "device_commands": tuple(self._ops.device_commands.values()),
            "batch_manifests": tuple(self._ops.batches.values()),
        }
        return [_record_to_row(rec) for rec in collections.get(table_name, ())]

    def _apply_extra_filter(
        self,
        rows: list[dict[str, object]],
        flt: EntityFilterColumnSpec,
        *,
        raw_value: str,
    ) -> list[dict[str, object]]:
        target = _normalize_value(raw_value, flt.normalize)
        if flt.related_table is not None:
            rel_rows = self._table_rows(flt.related_table)
            join_col = flt.related_join_column or flt.column_name
            src_col = flt.related_source_column or join_col
            allowed_keys = {
                r.get(join_col)
                for r in rel_rows
                if r.get(flt.column_name) is not None
                and _normalize_value(str(r.get(flt.column_name)), flt.normalize) == target
            }
            return [r for r in rows if r.get(src_col) in allowed_keys]
        return [
            r
            for r in rows
            if r.get(flt.column_name) is not None
            and _normalize_value(str(r.get(flt.column_name)), flt.normalize) == target
        ]

    async def count_entities(self, specs: Sequence[EntityTableSpec]) -> Mapping[str, int]:
        counts: dict[str, int] = {}
        for spec in specs:
            if spec.table_name is not None:
                counts[spec.entity_key] = len(self._table_rows(spec.table_name))
            elif spec.count_sum_table is not None and spec.count_sum_column is not None:
                total = 0
                for row in self._table_rows(spec.count_sum_table):
                    if (
                        spec.count_sum_not_null_column is not None
                        and row.get(spec.count_sum_not_null_column) is None
                    ):
                        continue
                    raw_num = row.get(spec.count_sum_column, 0)
                    if isinstance(raw_num, int) and not isinstance(raw_num, bool):
                        total += raw_num
                counts[spec.entity_key] = total
            else:
                counts[spec.entity_key] = 0
        return counts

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
        rows = self._table_rows(spec.table_name)
        for col_name, expected in spec.default_filters:
            rows = [r for r in rows if r.get(col_name) == expected]
        if connection_id and connection_id.strip() and spec.connection_id_column is not None:
            clean_conn = connection_id.strip()
            rows = [r for r in rows if r.get(spec.connection_id_column) == clean_conn]
        if status and status.strip() and spec.status_column is not None:
            clean_status = status.strip().upper()
            rows = [
                r
                for r in rows
                if r.get(spec.status_column) is not None
                and str(r.get(spec.status_column)).upper() == clean_status
            ]
        for flt in spec.extra_filters:
            raw_val = extra_filters.get(flt.param_name)
            if (not raw_val or not raw_val.strip()) and flt.fallback_to_status:
                raw_val = status
            if raw_val and raw_val.strip():
                rows = self._apply_extra_filter(rows, flt, raw_value=raw_val)
        if query and query.strip() and spec.search_columns:
            needle = query.strip().lower()
            rows = [
                r
                for r in rows
                if any(
                    r.get(col) is not None and needle in str(r.get(col)).lower()
                    for col in spec.search_columns
                )
            ]
        return OpsPage(items=tuple(rows[offset : offset + limit]), total_count=len(rows))

    async def get_row_by_id(
        self,
        spec: EntityTableSpec,
        *,
        record_id: str,
    ) -> Mapping[str, object] | None:
        clean_id = record_id.strip()
        if not clean_id or spec.table_name is None:
            return None
        for row in self._table_rows(spec.table_name):
            if row.get("id") == clean_id or row.get(spec.primary_key) == clean_id:
                return row
        return None

    async def run_orphan_checks(
        self,
        rules: Sequence[OrphanCheckRule],
    ) -> tuple[OrphanCheckItemDto, ...]:
        results: list[OrphanCheckItemDto] = []
        for rule in rules:
            target_keys = {
                str(r.get(rule.target_key_column))
                for r in self._table_rows(rule.target_table)
                if r.get(rule.target_key_column) is not None
            }
            orphan_keys: list[str] = []
            for row in self._table_rows(rule.source_table):
                if not all(_matches_orphan_predicate(row, p) for p in rule.source_predicates):
                    continue
                fk_val = row.get(rule.source_fk_column)
                if fk_val is None or str(fk_val) not in target_keys:
                    src_key = row.get(rule.source_key_column)
                    if src_key is not None:
                        orphan_keys.append(str(src_key))
            orphan_keys.sort()
            results.append(
                OrphanCheckItemDto(
                    check_key=rule.check_key,
                    label=rule.label,
                    source_entity_key=rule.source_entity_key,
                    target_entity_key=rule.target_entity_key,
                    orphan_count=len(orphan_keys),
                    sample_keys=tuple(orphan_keys[:25]),
                )
            )
        return tuple(results)


__all__ = ["InMemoryEnergyGenericEntityStore", "_normalize_value"]
