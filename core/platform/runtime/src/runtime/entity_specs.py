"""Pure declarative entity inspection, orphan-check, and rule specs (zero FastAPI/SQLAlchemy)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum

from seedwork import JsonValue


class PiiVisibilityMode(StrEnum):
    """Explicit PII rendering strategy resolved from operator capability."""

    MASKED = "MASKED"
    UNMASKED = "UNMASKED"


class PiiMaskStrategy(StrEnum):
    """Industry-agnostic server-side masking strategy applied when visibility is MASKED."""

    NONE = "NONE"
    NAME = "NAME"
    EMAIL = "EMAIL"
    PHONE = "PHONE"
    ADDRESS = "ADDRESS"
    REDACT = "REDACT"


class ColumnDataType(StrEnum):
    """Canonical column data types driving generic tabular UI rendering and formatting."""

    STRING = "string"
    NUMBER = "number"
    INTEGER = "integer"
    BOOLEAN = "boolean"
    TIMESTAMP = "timestamp"
    ENUM = "enum"
    BADGE = "badge"


class EntityStorageTier(StrEnum):
    """Backing persistence tier for a registered canonical entity."""

    POSTGRES = "POSTGRES"
    LAKEHOUSE_PARQUET = "LAKEHOUSE_PARQUET"


class FilterNormalization(StrEnum):
    """Normalization rule applied to inbound query-parameter filter values."""

    STRIP = "strip"
    UPPER = "upper"
    LOWER = "lower"


class RelationshipDirection(StrEnum):
    """Semantic traversal direction for a declarative entity relationship edge."""

    PARENT = "PARENT"
    CHILD = "CHILD"


class KpiAggregation(StrEnum):
    """Declarative aggregation mode executed by PlatformHealthOverviewService."""

    COUNT = "COUNT"
    RATIO_PCT = "RATIO_PCT"


def to_json_scalar(val: object) -> JsonValue:
    """Convert Python/Arrow/SQLAlchemy values into deterministic JSON-compatible scalars."""
    if val is None or isinstance(val, (str, int, float, bool)):
        return val
    if isinstance(val, StrEnum):
        return val.value
    if isinstance(val, datetime):
        return (
            val.astimezone(UTC) if val.tzinfo is not None else val.replace(tzinfo=UTC)
        ).isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, dict):
        return {str(k): to_json_scalar(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [to_json_scalar(item) for item in val]
    return str(val)


@dataclass(frozen=True)
class EntityColumnSpec:
    """Declarative metadata for one visible column in a canonical entity table."""

    key: str
    label: str
    data_type: ColumnDataType
    primary: bool = False
    pii: bool = False
    pii_mask: PiiMaskStrategy = PiiMaskStrategy.NONE
    filterable: bool = True
    sortable: bool = True
    hidden_by_default: bool = False


@dataclass(frozen=True)
class EntityExtraFieldSpec:
    """Declarative metadata for an extra serialized row field not shown as a table column."""

    key: str
    pii_mask: PiiMaskStrategy = PiiMaskStrategy.NONE


@dataclass(frozen=True)
class EntityFilterColumnSpec:
    """Declarative query-parameter equality or related-table EXISTS filter rule."""

    param_name: str
    column_name: str
    normalize: FilterNormalization = FilterNormalization.STRIP
    allowed_values: frozenset[str] = frozenset()
    error_code: str | None = None
    fallback_to_status: bool = False
    related_table: str | None = None
    related_source_column: str | None = None
    related_join_column: str | None = None


@dataclass(frozen=True)
class EntitySortKeySpec:
    """Declarative ORDER BY clause element for deterministic entity pagination."""

    column_name: str
    descending: bool = True
    nulls_last: bool = False


@dataclass(frozen=True)
class EntityRelationshipSpec:
    """Declarative whitelisted foreign-key relationship edge between two canonical entities."""

    target_entity_key: str
    source_column: str
    target_column: str
    direction: RelationshipDirection
    label: str


@dataclass(frozen=True)
class HealthKpiSpec:
    """Declarative optional industry KPI card executed generically by Root 1."""

    key: str
    label: str
    entity_key: str
    aggregation: KpiAggregation = KpiAggregation.COUNT
    filter_column: str | None = None
    filter_values: tuple[str, ...] = ()
    timestamp_column: str | None = None
    window_hours: int | None = None
    severity_threshold: int | None = None


@dataclass(frozen=True)
class EntityTableSpec:
    """Declarative schema, filtering, sorting, and PII specification for one canonical entity."""

    entity_key: str
    label: str
    canonical_entity_type: str
    primary_key: str
    table_name: str | None = None
    id_column: str = "id"
    storage_tier: EntityStorageTier = EntityStorageTier.POSTGRES
    pii_protected: bool = False
    columns: tuple[EntityColumnSpec, ...] = ()
    extra_serialized_fields: tuple[EntityExtraFieldSpec, ...] = ()
    search_columns: tuple[str, ...] = ()
    relationships: tuple[EntityRelationshipSpec, ...] = ()
    status_column: str | None = None
    status_normalize: FilterNormalization = FilterNormalization.UPPER
    connection_id_column: str | None = None
    default_filters: tuple[tuple[str, bool | str], ...] = ()
    extra_filters: tuple[EntityFilterColumnSpec, ...] = ()
    order_by: tuple[EntitySortKeySpec, ...] = ()
    detail_order_by: tuple[EntitySortKeySpec, ...] = ()
    supports_detail: bool = True
    connection_scoped: bool = True
    explorer_visible: bool = True
    non_pii_lineage_payload: bool = False
    count_sum_table: str | None = None
    count_sum_column: str | None = None
    count_sum_not_null_column: str | None = None


@dataclass(frozen=True)
class OrphanFilterPredicate:
    """Declarative WHERE predicate narrowing source rows eligible for an orphan FK check."""

    column_name: str
    equals: bool | str | None = None
    in_values: tuple[str, ...] = ()
    is_not_null: bool = False


@dataclass(frozen=True)
class OrphanCheckRule:
    """Declarative non-blocking business-key referential integrity check across two tables."""

    check_key: str
    label: str
    source_entity_key: str
    target_entity_key: str
    source_table: str
    source_key_column: str
    source_fk_column: str
    target_table: str
    target_key_column: str
    source_predicates: tuple[OrphanFilterPredicate, ...] = ()


@dataclass(frozen=True)
class DeliveryWorkflowIdRule:
    """Declarative rule deriving an originating workflow ID from a DeliveryLedgerEntry."""

    entity_types: frozenset[str]
    direct_correlation_prefixes: tuple[str, ...]
    direct_idempotency_prefixes: tuple[str, ...] = ()
    fallback_correlation_prefix: str | None = ""


@dataclass(frozen=True)
class WorkflowPrefixPresentationRule:
    """Declarative rule formatting a workflow ID prefix for operator-facing workflow listings."""

    prefix: str
    trigger_label: str
    tags: tuple[str, ...] | None = None
    target_template: str | None = None
    max_suffix_length: int | None = None
    omit_target_if_empty: bool = False
    use_full_workflow_id: bool = False


__all__ = [
    "ColumnDataType",
    "DeliveryWorkflowIdRule",
    "EntityColumnSpec",
    "EntityExtraFieldSpec",
    "EntityFilterColumnSpec",
    "EntityRelationshipSpec",
    "EntitySortKeySpec",
    "EntityStorageTier",
    "EntityTableSpec",
    "FilterNormalization",
    "HealthKpiSpec",
    "KpiAggregation",
    "OrphanCheckRule",
    "OrphanFilterPredicate",
    "PiiMaskStrategy",
    "PiiVisibilityMode",
    "RelationshipDirection",
    "WorkflowPrefixPresentationRule",
    "to_json_scalar",
]
