"""Declarative EntityTableSpecs for Profile Read Batches & Commands in Operations Cockpit Data Explorer."""

from __future__ import annotations

from enum import StrEnum

from energy.domain.entity_specs_ops import EnergyFilterParam
from energy.domain.models import EnergyEntity
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityExtraFieldSpec,
    EntityFilterColumnSpec,
    EntityRelationshipSpec,
    EntitySortKeySpec,
    EntityStorageTier,
    EntityTableSpec,
    FilterNormalization,
    RelationshipDirection,
)


class ProfileReadBatchFilterParam(StrEnum):
    """Query filter parameter names declared on the Profile Read Batches EntityTableSpec."""

    PROFILE_NAME = "profile_name"
    COMMAND_TO = "command_to"
    SOURCE_SYSTEM = "source_system"


PROFILE_READ_BATCHES_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.PROFILE_READ_BATCH.explorer_key,
    label="Profile Read Batches",
    canonical_entity_type=EnergyEntity.PROFILE_READ_BATCH.value,
    primary_key="request_id",
    table_name="profile_read_batches",
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_scoped=False,
    non_pii_lineage_payload=True,
    status_column="status",
    search_columns=(
        "id",
        "request_id",
        "source_system",
        "key_reference",
        "profile_name",
        "profile_obis",
        "temporal_workflow_id",
    ),
    relationships=(
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
            source_column="id",
            target_column="batch_id",
            direction=RelationshipDirection.CHILD,
            label="Profile Read Commands",
        ),
    ),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=ProfileReadBatchFilterParam.PROFILE_NAME.value,
            column_name="profile_name",
            normalize=FilterNormalization.UPPER,
        ),
        EntityFilterColumnSpec(
            param_name=ProfileReadBatchFilterParam.COMMAND_TO.value,
            column_name="command_to",
            normalize=FilterNormalization.STRIP,
        ),
        EntityFilterColumnSpec(
            param_name=ProfileReadBatchFilterParam.SOURCE_SYSTEM.value,
            column_name="source_system",
            normalize=FilterNormalization.STRIP,
        ),
    ),
    order_by=(
        EntitySortKeySpec("created_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    columns=(
        EntityColumnSpec("request_id", "Request ID", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("profile_name", "Profile", ColumnDataType.ENUM),
        EntityColumnSpec("command_to", "Target", ColumnDataType.ENUM),
        EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
        EntityColumnSpec("total_devices", "Devices", ColumnDataType.INTEGER),
        EntityColumnSpec("succeeded_count", "Succeeded", ColumnDataType.INTEGER),
        EntityColumnSpec("failed_count", "Failed", ColumnDataType.INTEGER),
        EntityColumnSpec("created_at_utc", "Created At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("source_system"),
        EntityExtraFieldSpec("key_reference"),
        EntityExtraFieldSpec("profile_obis"),
        EntityExtraFieldSpec("priority"),
        EntityExtraFieldSpec("partial_count"),
        EntityExtraFieldSpec("no_data_count"),
        EntityExtraFieldSpec("expired_count"),
        EntityExtraFieldSpec("temporal_workflow_id"),
        EntityExtraFieldSpec("start_date_utc"),
        EntityExtraFieldSpec("end_date_utc"),
        EntityExtraFieldSpec("expiry_at_utc"),
        EntityExtraFieldSpec("completed_at_utc"),
    ),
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
    relationships=(
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.PROFILE_READ_BATCH.explorer_key,
            source_column="batch_id",
            target_column="id",
            direction=RelationshipDirection.PARENT,
            label="Profile Read Batch",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.METER_ASSET.explorer_key,
            source_column="device_id",
            target_column="meter_serial",
            direction=RelationshipDirection.PARENT,
            label="Meter Asset",
        ),
    ),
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
        EntityFilterColumnSpec(
            param_name=ProfileReadBatchFilterParam.PROFILE_NAME.value,
            column_name="profile_name",
            normalize=FilterNormalization.UPPER,
            related_table="profile_read_batches",
            related_source_column="batch_id",
            related_join_column="id",
        ),
        EntityFilterColumnSpec(
            param_name=ProfileReadBatchFilterParam.COMMAND_TO.value,
            column_name="command_to",
            normalize=FilterNormalization.STRIP,
            related_table="profile_read_batches",
            related_source_column="batch_id",
            related_join_column="id",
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

__all__ = [
    "PROFILE_READ_BATCHES_SPEC",
    "PROFILE_READ_COMMANDS_SPEC",
    "ProfileReadBatchFilterParam",
]
