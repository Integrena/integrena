"""Declarative EntityTableSpec for the OBIS Code Catalog in Operations Cockpit Data Explorer."""

from __future__ import annotations

from enum import StrEnum

from energy.domain.models import EnergyEntity
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityExtraFieldSpec,
    EntityFilterColumnSpec,
    EntitySortKeySpec,
    EntityStorageTier,
    EntityTableSpec,
    FilterNormalization,
)


class ObisFilterParam(StrEnum):
    """Query filter parameter names declared on the OBIS Code Catalog EntityTableSpec."""

    OBIS_CATEGORY = "category"
    VENDOR_SCOPE = "vendor_scope"


OBIS_CODES_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.OBIS_CODE.explorer_key,
    label="OBIS Code Catalog",
    canonical_entity_type=EnergyEntity.OBIS_CODE.value,
    primary_key="obis_code_dotted",
    table_name="obis_code_definitions",
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_scoped=False,
    non_pii_lineage_payload=True,
    search_columns=(
        "id",
        "obis_code_canonical",
        "obis_code_dotted",
        "display_name",
        "plain_english_description",
        "vendor_scope",
    ),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=ObisFilterParam.OBIS_CATEGORY.value,
            column_name="category",
            normalize=FilterNormalization.UPPER,
        ),
        EntityFilterColumnSpec(
            param_name=ObisFilterParam.VENDOR_SCOPE.value,
            column_name="vendor_scope",
            normalize=FilterNormalization.LOWER,
        ),
    ),
    order_by=(
        EntitySortKeySpec("category", descending=False),
        EntitySortKeySpec("obis_code_dotted", descending=False),
    ),
    columns=(
        EntityColumnSpec("obis_code_dotted", "OBIS Code", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("obis_code_canonical", "Dash-Colon Format", ColumnDataType.STRING),
        EntityColumnSpec("display_name", "Plain-English Name", ColumnDataType.STRING),
        EntityColumnSpec("category", "Category", ColumnDataType.ENUM),
        EntityColumnSpec("unit", "Unit", ColumnDataType.STRING),
        EntityColumnSpec("vendor_scope", "Vendor Scope", ColumnDataType.STRING),
        EntityColumnSpec("is_diagnostic_sentinel", "Diagnostic Sentinel", ColumnDataType.BOOLEAN),
        EntityColumnSpec("is_active", "Active", ColumnDataType.BOOLEAN),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("plain_english_description"),
        EntityExtraFieldSpec("reading_kind"),
        EntityExtraFieldSpec("unit_label"),
        EntityExtraFieldSpec("tariff_tier"),
        EntityExtraFieldSpec("applicable_profiles"),
        EntityExtraFieldSpec("is_builtin"),
        EntityExtraFieldSpec("created_by"),
        EntityExtraFieldSpec("updated_by"),
        EntityExtraFieldSpec("created_at_utc"),
    ),
)

__all__ = ["OBIS_CODES_SPEC", "ObisFilterParam"]
