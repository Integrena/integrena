"""Declarative Energy EntityTableSpec catalog for CIM master-data entities."""

from __future__ import annotations

from energy.domain.entity_specs_ops import (
    DEVICE_COMMANDS_SPEC,
    INTERVAL_READINGS_SPEC,
    METER_EVENTS_SPEC,
    SERVICE_ORDERS_SPEC,
    WORK_ORDERS_SPEC,
)
from energy.domain.models import (
    CanonicalSyncEntityType,
    DataExplorerEntityKey,
    EnergyFilterParam,
)
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityExtraFieldSpec,
    EntityFilterColumnSpec,
    EntitySortKeySpec,
    EntityStorageTier,
    EntityTableSpec,
    FilterNormalization,
    PiiMaskStrategy,
)

CONSUMERS_SPEC = EntityTableSpec(
    entity_key=DataExplorerEntityKey.CONSUMERS.value,
    label="Consumers",
    canonical_entity_type=CanonicalSyncEntityType.CONSUMER.value,
    primary_key="account_number",
    table_name=DataExplorerEntityKey.CONSUMERS.value,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=True,
    connection_id_column="source_connection_id",
    status_column="lifecycle_status",
    search_columns=("id", "account_number", "billing_cycle", "consumer_type"),
    order_by=(
        EntitySortKeySpec("updated_at_utc", descending=True),
        EntitySortKeySpec("account_number", descending=False),
    ),
    columns=(
        EntityColumnSpec("account_number", "Account Number", ColumnDataType.STRING, primary=True),
        EntityColumnSpec(
            "full_name",
            "Customer Name",
            ColumnDataType.STRING,
            pii=True,
            pii_mask=PiiMaskStrategy.NAME,
        ),
        EntityColumnSpec("consumer_type", "Type", ColumnDataType.ENUM),
        EntityColumnSpec(
            "email", "Email", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.EMAIL
        ),
        EntityColumnSpec(
            "phone", "Phone", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.PHONE
        ),
        EntityColumnSpec("billing_cycle", "Billing Cycle", ColumnDataType.STRING),
        EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("effective_from_utc"),
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
    ),
)

PREMISES_SPEC = EntityTableSpec(
    entity_key=DataExplorerEntityKey.PREMISES.value,
    label="Premises",
    canonical_entity_type=CanonicalSyncEntityType.PREMISE.value,
    primary_key="premise_code",
    table_name=DataExplorerEntityKey.PREMISES.value,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=True,
    connection_id_column="source_connection_id",
    search_columns=("id", "premise_code", "city", "state_region", "postal_code"),
    order_by=(
        EntitySortKeySpec("updated_at_utc", descending=True),
        EntitySortKeySpec("premise_code", descending=False),
    ),
    columns=(
        EntityColumnSpec("premise_code", "Premise Code", ColumnDataType.STRING, primary=True),
        EntityColumnSpec(
            "street_address",
            "Street Address",
            ColumnDataType.STRING,
            pii=True,
            pii_mask=PiiMaskStrategy.ADDRESS,
        ),
        EntityColumnSpec("city", "City", ColumnDataType.STRING),
        EntityColumnSpec("state_region", "State / Region", ColumnDataType.STRING),
        EntityColumnSpec("postal_code", "Postal Code", ColumnDataType.STRING),
        EntityColumnSpec("country_code", "Country", ColumnDataType.STRING),
        EntityColumnSpec("premise_type", "Premise Type", ColumnDataType.ENUM),
        EntityColumnSpec(
            "latitude",
            "Latitude",
            ColumnDataType.NUMBER,
            pii=True,
            pii_mask=PiiMaskStrategy.REDACT,
            hidden_by_default=True,
        ),
        EntityColumnSpec(
            "longitude",
            "Longitude",
            ColumnDataType.NUMBER,
            pii=True,
            pii_mask=PiiMaskStrategy.REDACT,
            hidden_by_default=True,
        ),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
    ),
)

SERVICE_POINTS_SPEC = EntityTableSpec(
    entity_key=DataExplorerEntityKey.SERVICE_POINTS.value,
    label="Service Points",
    canonical_entity_type=CanonicalSyncEntityType.SERVICE_POINT.value,
    primary_key="service_point_code",
    table_name=DataExplorerEntityKey.SERVICE_POINTS.value,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    connection_id_column="source_connection_id",
    status_column="lifecycle_status",
    search_columns=("id", "service_point_code", "premise_code", "account_number"),
    order_by=(
        EntitySortKeySpec("updated_at_utc", descending=True),
        EntitySortKeySpec("service_point_code", descending=False),
    ),
    columns=(
        EntityColumnSpec(
            "service_point_code", "Service Point Code", ColumnDataType.STRING, primary=True
        ),
        EntityColumnSpec("premise_code", "Premise Code", ColumnDataType.STRING),
        EntityColumnSpec("account_number", "Account Number", ColumnDataType.STRING),
        EntityColumnSpec("commodity_type", "Commodity", ColumnDataType.ENUM),
        EntityColumnSpec("voltage_level", "Voltage", ColumnDataType.STRING),
        EntityColumnSpec("service_class", "Service Class", ColumnDataType.STRING),
        EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
    ),
)

METER_ASSETS_SPEC = EntityTableSpec(
    entity_key=DataExplorerEntityKey.METER_ASSETS.value,
    label="Meter Assets",
    canonical_entity_type=CanonicalSyncEntityType.METER_ASSET.value,
    primary_key="meter_serial",
    table_name=DataExplorerEntityKey.METER_ASSETS.value,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    non_pii_lineage_payload=True,
    connection_id_column="source_connection_id",
    status_column="lifecycle_status",
    default_filters=(("is_current", True),),
    search_columns=("id", "meter_serial", "service_point_code"),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.HES_VENDOR.value,
            column_name=EnergyFilterParam.HES_VENDOR.value,
            normalize=FilterNormalization.LOWER,
            related_table=DataExplorerEntityKey.METER_HES_BINDINGS.value,
            related_source_column="meter_serial",
            related_join_column="meter_serial",
        ),
    ),
    order_by=(
        EntitySortKeySpec("effective_from_utc", descending=True),
        EntitySortKeySpec("meter_serial", descending=False),
    ),
    detail_order_by=(
        EntitySortKeySpec("is_current", descending=True),
        EntitySortKeySpec("effective_from_utc", descending=True),
    ),
    columns=(
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("service_point_code", "Service Point", ColumnDataType.STRING),
        EntityColumnSpec("manufacturer", "Manufacturer", ColumnDataType.STRING),
        EntityColumnSpec("model_code", "Model", ColumnDataType.STRING),
        EntityColumnSpec("iana_timezone", "Timezone", ColumnDataType.STRING),
        EntityColumnSpec("multiplier", "CT/PT Multiplier", ColumnDataType.NUMBER),
        EntityColumnSpec("register_digits", "Register Digits", ColumnDataType.INTEGER),
        EntityColumnSpec("is_solar_bidirectional", "Solar Bi-Dir", ColumnDataType.BOOLEAN),
        EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
        EntityColumnSpec("effective_from_utc", "Effective From", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("effective_to_utc"),
        EntityExtraFieldSpec("is_current"),
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
    ),
)

METER_HES_BINDINGS_SPEC = EntityTableSpec(
    entity_key=DataExplorerEntityKey.METER_HES_BINDINGS.value,
    label="Meter HES Bindings",
    canonical_entity_type=CanonicalSyncEntityType.METER_HES_BINDING.value,
    primary_key="meter_serial",
    table_name=DataExplorerEntityKey.METER_HES_BINDINGS.value,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    non_pii_lineage_payload=True,
    connection_id_column="source_connection_id",
    search_columns=("id", "meter_serial", "hes_vendor", "hes_endpoint_key", "hes_device_id"),
    extra_filters=(
        EntityFilterColumnSpec(
            param_name=EnergyFilterParam.HES_VENDOR.value,
            column_name=EnergyFilterParam.HES_VENDOR.value,
            normalize=FilterNormalization.LOWER,
            fallback_to_status=True,
        ),
    ),
    order_by=(
        EntitySortKeySpec("updated_at_utc", descending=True),
        EntitySortKeySpec("meter_serial", descending=False),
    ),
    columns=(
        EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.ENUM),
        EntityColumnSpec("hes_endpoint_key", "HES Endpoint", ColumnDataType.STRING),
        EntityColumnSpec("hes_device_id", "HES Device ID", ColumnDataType.STRING),
        EntityColumnSpec("protocol", "Protocol", ColumnDataType.ENUM),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
    ),
)

GRID_TOPOLOGY_SPEC = EntityTableSpec(
    entity_key=DataExplorerEntityKey.GRID_TOPOLOGY.value,
    label="Grid Topology",
    canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY.value,
    primary_key="service_point_code",
    table_name=DataExplorerEntityKey.GRID_TOPOLOGY.value,
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=False,
    non_pii_lineage_payload=True,
    connection_id_column="source_connection_id",
    search_columns=("id", "service_point_code", "substation_id", "feeder_id", "transformer_id"),
    order_by=(
        EntitySortKeySpec("updated_at_utc", descending=True),
        EntitySortKeySpec("service_point_code", descending=False),
    ),
    columns=(
        EntityColumnSpec(
            "service_point_code", "Service Point Code", ColumnDataType.STRING, primary=True
        ),
        EntityColumnSpec("substation_id", "Substation ID", ColumnDataType.STRING),
        EntityColumnSpec("feeder_id", "Feeder ID", ColumnDataType.STRING),
        EntityColumnSpec("transformer_id", "Transformer ID", ColumnDataType.STRING),
        EntityColumnSpec("phase_configuration", "Phase", ColumnDataType.ENUM),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("source_event_id"),
    ),
)

ENERGY_ENTITY_TABLE_SPECS: tuple[EntityTableSpec, ...] = (
    CONSUMERS_SPEC,
    PREMISES_SPEC,
    SERVICE_POINTS_SPEC,
    METER_ASSETS_SPEC,
    METER_HES_BINDINGS_SPEC,
    GRID_TOPOLOGY_SPEC,
    SERVICE_ORDERS_SPEC,
    WORK_ORDERS_SPEC,
    METER_EVENTS_SPEC,
    DEVICE_COMMANDS_SPEC,
    INTERVAL_READINGS_SPEC,
)

__all__ = [
    "CONSUMERS_SPEC",
    "DEVICE_COMMANDS_SPEC",
    "ENERGY_ENTITY_TABLE_SPECS",
    "GRID_TOPOLOGY_SPEC",
    "INTERVAL_READINGS_SPEC",
    "METER_ASSETS_SPEC",
    "METER_EVENTS_SPEC",
    "METER_HES_BINDINGS_SPEC",
    "PREMISES_SPEC",
    "SERVICE_ORDERS_SPEC",
    "SERVICE_POINTS_SPEC",
    "WORK_ORDERS_SPEC",
]
