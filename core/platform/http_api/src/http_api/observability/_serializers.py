"""Shared internal serializers and SQL predicate helpers for Root-1 observability engines."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import ColumnElement, MetaData

from entity_map import GlobalEntityMapEntry
from runtime.entity_specs import EntityTableSpec
from seedwork import JsonDict
from strace import TraceLineageItemDTO, TraceStatus


def serialize_gem_entry(entry: GlobalEntityMapEntry) -> JsonDict:
    """Serialize one GlobalEntityMapEntry into the standard Cockpit API dict shape."""
    return {
        "id": entry.id,
        "group_id": entry.group_id,
        "connection_id": entry.connection_id,
        "external_system": entry.external_system,
        "external_entity": entry.external_entity,
        "external_id": entry.external_id,
        "entity_type": entry.entity_type,
        "lifecycle_state": entry.lifecycle_state.value,
        "last_operation": entry.last_operation.value,
        "sync_status": entry.sync_status.value,
        "last_trace_id": entry.last_trace_id,
        "last_error_code": entry.last_error_code,
        "last_error_summary": entry.last_error_summary,
    }


def serialize_trace_item(item: TraceLineageItemDTO) -> JsonDict:
    """Serialize one TraceLineageItemDTO into the standard Cockpit API dict shape."""
    return {
        "trace_id": item.trace_id,
        "parent_trace_id": item.parent_trace_id,
        "original_trace_id": item.original_trace_id,
        "correlation_id": item.correlation_id,
        "status": item.status.value if isinstance(item.status, TraceStatus) else str(item.status),
        "primary_layer": item.primary_layer,
        "replay_count": item.replay_count,
        "created_at": (
            item.created_at.isoformat()
            if isinstance(item.created_at, datetime)
            else item.created_at
        ),
    }


def build_default_filter_predicates(
    metadata: MetaData,
    spec: EntityTableSpec,
) -> list[ColumnElement[bool]]:
    """Build SQLAlchemy WHERE predicates for an EntityTableSpec's declarative default_filters."""
    if spec.table_name is None or spec.table_name not in metadata.tables:
        return []
    table = metadata.tables[spec.table_name]
    predicates: list[ColumnElement[bool]] = []
    for col_name, expected in spec.default_filters:
        if col_name not in table.c:
            continue
        col = table.c[col_name]
        predicates.append(col.is_(expected) if isinstance(expected, bool) else col == expected)
    return predicates


__all__ = [
    "build_default_filter_predicates",
    "serialize_gem_entry",
    "serialize_trace_item",
]
