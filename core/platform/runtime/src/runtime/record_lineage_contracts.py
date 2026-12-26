"""Generic Layer-1 record-detail lineage DTOs and empty-envelope serializer.

Vertical modules project domain-specific cross-entity links into ``RecordContextItemDto``
entries so the Layer-1 Operations Cockpit UI renders linked context declaratively with
zero vertical field leakage.
"""

from __future__ import annotations

from dataclasses import dataclass

from seedwork import JsonDict


@dataclass(frozen=True, slots=True)
class RecordContextItemDto:
    """Declarative linked-context entry rendered by generic record detail screens."""

    key: str
    label: str
    value: str
    target_entity_key: str | None = None
    target_record_id: str | None = None
    search_entity_key: str | None = None
    search_query: str | None = None


def serialize_record_context_item_dict(item: RecordContextItemDto) -> JsonDict:
    """Serialize a ``RecordContextItemDto`` into its wire JSON mapping."""
    return {
        "key": item.key,
        "label": item.label,
        "value": item.value,
        "target_entity_key": item.target_entity_key,
        "target_record_id": item.target_record_id,
        "search_entity_key": item.search_entity_key,
        "search_query": item.search_query,
    }


def empty_record_lineage_dict() -> JsonDict:
    """Return the canonical empty Layer-1 record lineage envelope."""
    return {
        "context_items": [],
        "raw_event": None,
        "batches": [],
        "deliveries": [],
        "gem_entries": [],
        "traces": [],
        "workflow_id": None,
    }


__all__ = [
    "RecordContextItemDto",
    "empty_record_lineage_dict",
    "serialize_record_context_item_dict",
]
