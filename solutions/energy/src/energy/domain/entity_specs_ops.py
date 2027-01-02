"""Declarative EntityTableSpec definitions for Energy operational & event entities."""

from __future__ import annotations

from enum import StrEnum

from energy.domain.models import (
    EnergyEntity,
    MeterEventCategory,
    MeterEventSeverity,
)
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
    PiiMaskStrategy,
    RelationshipDirection,
)


class EnergyFilterParam(StrEnum):
    """Query filter parameter names declared on Energy EntityTableSpecs."""

    HES_VENDOR = "hes_vendor"
    BATCH_ID = "batch_id"
    OBIS_CODE = "obis_code"
    EVENT_CATEGORY = "event_category"
    SEVERITY = "severity"


SERVICE_ORDERS_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.SERVICE_ORDER.explorer_key,
    label="Service Orders",
    canonical_entity_type=EnergyEntity.SERVICE_ORDER.value,
    primary_key="external_order_id",
    table_name=EnergyEntity.SERVICE_ORDER.explorer_key,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_id_column="source_connection_id",
    status_column="status",
    search_columns=(
        "id",
        "external_order_id",
        "service_point_id",
        "meter_serial",
        "correlation_id",
    ),
    relationships=(
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
            source_column="service_point_id",
            target_column="service_point_code",
            direction=RelationshipDirection.PARENT,
            label="Service Point",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.METER_ASSET.explorer_key,
            source_column="meter_serial",
            target_column="meter_serial",
            direction=RelationshipDirection.PARENT,
            label="Meter Asset",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.PREMISE.explorer_key,
            source_column="premise_id",
            target_column="premise_code",
            direction=RelationshipDirection.PARENT,
            label="Premise",
        ),
    ),
    order_by=(
        EntitySortKeySpec("requested_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    columns=(
        EntityColumnSpec(
            "external_order_id", "External Order ID", ColumnDataType.STRING, primary=True
        ),
        EntityColumnSpec("order_type", "Order Type", ColumnDataType.ENUM),
        EntityColumnSpec("service_point_id", "Service Point", ColumnDataType.STRING),
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
        EntityColumnSpec("premise_id", "Premise", ColumnDataType.STRING),
        EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
        EntityColumnSpec("requested_at_utc", "Requested At", ColumnDataType.TIMESTAMP),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("correlation_id"),
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
        EntityExtraFieldSpec("completed_at_utc"),
    ),
)

WORK_ORDERS_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.WORK_ORDER.explorer_key,
    label="Work Orders",
    canonical_entity_type=EnergyEntity.WORK_ORDER.value,
    primary_key="external_work_order_id",
    table_name=EnergyEntity.WORK_ORDER.explorer_key,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_id_column="source_connection_id",
    status_column="status",
    search_columns=(
        "id",
        "external_work_order_id",
        "service_point_id",
        "meter_serial",
        "correlation_id",
    ),
    relationships=(
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
            source_column="service_point_id",
            target_column="service_point_code",
            direction=RelationshipDirection.PARENT,
            label="Service Point",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.METER_ASSET.explorer_key,
            source_column="meter_serial",
            target_column="meter_serial",
            direction=RelationshipDirection.PARENT,
            label="Meter Asset",
        ),
    ),
    order_by=(
        EntitySortKeySpec("created_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    columns=(
        EntityColumnSpec(
            "external_work_order_id",
            "External Work Order ID",
            ColumnDataType.STRING,
            primary=True,
        ),
        EntityColumnSpec("work_type", "Work Type", ColumnDataType.STRING),
        EntityColumnSpec("service_point_id", "Service Point", ColumnDataType.STRING),
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
        EntityColumnSpec("priority", "Priority", ColumnDataType.INTEGER),
        EntityColumnSpec("assigned_crew", "Assigned Crew", ColumnDataType.STRING),
        EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("premise_id"),
        EntityExtraFieldSpec("correlation_id"),
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
        EntityExtraFieldSpec("created_at_utc"),
        EntityExtraFieldSpec("completed_at_utc"),
    ),
)

METER_EVENTS_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.METER_EVENT.explorer_key,
    label="Meter Events",
    canonical_entity_type=EnergyEntity.METER_EVENT.value,
    primary_key="external_event_id",
    table_name=EnergyEntity.METER_EVENT.explorer_key,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_scoped=False,
    non_pii_lineage_payload=True,
    status_column="status",
    search_columns=(
        "id",
        "external_event_id",
        "meter_serial",
        "event_category",
        "event_type_code",
        "severity",
        "status",
        "feeder_id",
        "transformer_id",
        "service_point_id",
        "hes_vendor",
    ),
    relationships=(
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.METER_ASSET.explorer_key,
            source_column="meter_serial",
            target_column="meter_serial",
            direction=RelationshipDirection.PARENT,
            label="Meter Asset",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
            source_column="service_point_id",
            target_column="service_point_code",
            direction=RelationshipDirection.PARENT,
            label="Service Point",
        ),
    ),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.EVENT_CATEGORY.value,
            column_name=EnergyFilterParam.EVENT_CATEGORY.value,
            normalize=FilterNormalization.UPPER,
            allowed_values=frozenset(c.value for c in MeterEventCategory),
            error_code="INVALID_EVENT_CATEGORY",
        ),
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.SEVERITY.value,
            column_name=EnergyFilterParam.SEVERITY.value,
            normalize=FilterNormalization.UPPER,
            allowed_values=frozenset(s.value for s in MeterEventSeverity),
            error_code="INVALID_SEVERITY",
        ),
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.HES_VENDOR.value,
            column_name=EnergyFilterParam.HES_VENDOR.value,
            normalize=FilterNormalization.LOWER,
        ),
    ),
    order_by=(
        EntitySortKeySpec("detected_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    columns=(
        EntityColumnSpec(
            "external_event_id", "External Event ID", ColumnDataType.STRING, primary=True
        ),
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
        EntityColumnSpec("event_category", "Category", ColumnDataType.BADGE),
        EntityColumnSpec(
            "event_type_code", "Event Code", ColumnDataType.STRING, hidden_by_default=True
        ),
        EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.ENUM),
        EntityColumnSpec("severity", "Severity", ColumnDataType.BADGE),
        EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
        EntityColumnSpec("feeder_id", "Feeder", ColumnDataType.STRING),
        EntityColumnSpec("transformer_id", "Transformer", ColumnDataType.STRING),
        EntityColumnSpec("service_point_id", "Service Point", ColumnDataType.STRING),
        EntityColumnSpec("detected_at_utc", "Detected At", ColumnDataType.TIMESTAMP),
        EntityColumnSpec(
            "escalated_at_utc", "Escalated At", ColumnDataType.TIMESTAMP, hidden_by_default=True
        ),
        EntityColumnSpec(
            "resolved_at_utc", "Resolved At", ColumnDataType.TIMESTAMP, hidden_by_default=True
        ),
        EntityColumnSpec(
            "escalation_group_workflow_id",
            "Escalation Workflow",
            ColumnDataType.STRING,
            hidden_by_default=True,
        ),
        EntityColumnSpec(
            "details_json",
            "Event Details",
            ColumnDataType.STRING,
            filterable=False,
            sortable=False,
            hidden_by_default=True,
        ),
    ),
)

DEVICE_COMMANDS_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.DEVICE_COMMAND.explorer_key,
    label="Device Commands",
    canonical_entity_type=EnergyEntity.DEVICE_COMMAND.value,
    primary_key="external_command_id",
    table_name=EnergyEntity.DEVICE_COMMAND.explorer_key,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=True,
    connection_scoped=False,
    explorer_visible=False,
    status_column="status",
    search_columns=(
        "id",
        "external_command_id",
        "meter_serial",
        "account_number",
        "hes_command_id",
        "batch_id",
    ),
    relationships=(
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.METER_ASSET.explorer_key,
            source_column="meter_serial",
            target_column="meter_serial",
            direction=RelationshipDirection.PARENT,
            label="Meter Asset",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
            source_column="service_point_code",
            target_column="service_point_code",
            direction=RelationshipDirection.PARENT,
            label="Service Point",
        ),
        EntityRelationshipSpec(
            target_entity_key=EnergyEntity.CONSUMER.explorer_key,
            source_column="account_number",
            target_column="account_number",
            direction=RelationshipDirection.PARENT,
            label="Consumer",
        ),
    ),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.HES_VENDOR.value,
            column_name=EnergyFilterParam.HES_VENDOR.value,
            normalize=FilterNormalization.LOWER,
        ),
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.BATCH_ID.value,
            column_name=EnergyFilterParam.BATCH_ID.value,
            normalize=FilterNormalization.STRIP,
        ),
    ),
    order_by=(
        EntitySortKeySpec("dispatched_at_utc", descending=True, nulls_last=True),
        EntitySortKeySpec("expires_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    detail_order_by=(
        EntitySortKeySpec("dispatched_at_utc", descending=True, nulls_last=True),
        EntitySortKeySpec("expires_at_utc", descending=True),
        EntitySortKeySpec("id", descending=True),
    ),
    columns=(
        EntityColumnSpec(
            "external_command_id", "External Command ID", ColumnDataType.STRING, primary=True
        ),
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
        EntityColumnSpec(
            "account_number",
            "Account Number",
            ColumnDataType.STRING,
            pii=True,
            pii_mask=PiiMaskStrategy.REDACT,
        ),
        EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.ENUM),
        EntityColumnSpec("hes_transport", "HES Transport", ColumnDataType.ENUM),
        EntityColumnSpec("hes_dispatch_mode", "Dispatch Mode", ColumnDataType.ENUM),
        EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
        EntityColumnSpec("outcome_reason_code", "Reason Code", ColumnDataType.BADGE),
        EntityColumnSpec("outcome_detail", "Outcome Detail", ColumnDataType.STRING),
        EntityColumnSpec("dispatched_at_utc", "Dispatched At", ColumnDataType.TIMESTAMP),
        EntityColumnSpec("completed_at_utc", "Completed At", ColumnDataType.TIMESTAMP),
        EntityColumnSpec(
            "expires_at_utc", "Expires At", ColumnDataType.TIMESTAMP, hidden_by_default=True
        ),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("batch_id"),
        EntityExtraFieldSpec("service_point_code"),
        EntityExtraFieldSpec("hes_connection_id"),
        EntityExtraFieldSpec("hes_device_id"),
        EntityExtraFieldSpec("hes_command_id"),
        EntityExtraFieldSpec("rule_evaluation_json", pii_mask=PiiMaskStrategy.REDACT),
        EntityExtraFieldSpec("late_callback_json", pii_mask=PiiMaskStrategy.REDACT),
        EntityExtraFieldSpec("hes_delivery_ledger_id"),
        EntityExtraFieldSpec("mdm_callback_delivery_id"),
    ),
)

INTERVAL_READINGS_SPEC = EntityTableSpec(
    entity_key=EnergyEntity.INTERVAL_READINGS.explorer_key,
    label="Interval Readings",
    canonical_entity_type=EnergyEntity.INTERVAL_READINGS.value,
    primary_key="meter_serial",
    table_name=None,
    storage_tier=EntityStorageTier.LAKEHOUSE_PARQUET,
    pii_protected=False,
    supports_detail=False,
    count_sum_table="batch_manifests",
    count_sum_column="valid_row_count",
    count_sum_not_null_column="silver_uri",
    columns=(
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("measured_at_utc", "Measured At", ColumnDataType.TIMESTAMP),
        EntityColumnSpec("obis_code", "OBIS Code", ColumnDataType.STRING),
        EntityColumnSpec("reading_kind", "Reading Kind", ColumnDataType.ENUM),
        EntityColumnSpec("value", "Value", ColumnDataType.NUMBER),
        EntityColumnSpec("unit", "Unit", ColumnDataType.STRING),
        EntityColumnSpec("quality_flag", "Quality", ColumnDataType.BADGE),
        EntityColumnSpec("source_hes", "Source HES", ColumnDataType.ENUM),
        EntityColumnSpec("source_batch_id", "Source Batch ID", ColumnDataType.STRING),
    ),
)

__all__ = [
    "DEVICE_COMMANDS_SPEC",
    "INTERVAL_READINGS_SPEC",
    "METER_EVENTS_SPEC",
    "SERVICE_ORDERS_SPEC",
    "WORK_ORDERS_SPEC",
    "EnergyFilterParam",
]
