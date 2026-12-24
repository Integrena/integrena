"""Declarative EntityTableSpec for Profile Read Commands in Operations Cockpit Data Explorer."""

from __future__ import annotations

from energy.domain.entity_specs_ops import EnergyFilterParam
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

PROFILE_READ_COMMANDS_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
    label="Profile Read Commands",
    canonical_entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
    primary_key="tracking_id",
    table_name="profile_read_commands",
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_scoped=False,
    non_pii_lineage_payload=True,
    status_column="status",
    search_columns=("id", "batch_id", "device_id", "tracking_id", "hes_vendor", "error_code"),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.BATCH_ID.value,
            column_name="batch_id",
            normalize=FilterNormalization.STRIP,
        ),
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.HES_VENDOR.value,
            column_name="hes_vendor",
            normalize=FilterNormalization.LOWER,
        ),
    ),
    order_by=(
        EntitySortKeySpec("updated_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    columns=(
        EntityColumnSpec("tracking_id", "Tracking ID", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("device_id", "Device ID", ColumnDataType.STRING),
        EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
        EntityColumnSpec("attempts_used", "Attempts", ColumnDataType.INTEGER),
        EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.STRING),
        EntityColumnSpec("records_published", "Captures Published", ColumnDataType.INTEGER),
        EntityColumnSpec("error_code", "Error Code", ColumnDataType.STRING),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("batch_id"),
        EntityExtraFieldSpec("hes_connection_id"),
        EntityExtraFieldSpec("bronze_uri"),
        EntityExtraFieldSpec("delivery_ledger_id"),
        EntityExtraFieldSpec("status_delivery_ledger_id"),
        EntityExtraFieldSpec("error_message"),
        EntityExtraFieldSpec("next_attempt_at_utc"),
        EntityExtraFieldSpec("execution_started_at_utc"),
        EntityExtraFieldSpec("completed_at_utc"),
    ),
)

__all__ = ["PROFILE_READ_COMMANDS_SPEC"]
