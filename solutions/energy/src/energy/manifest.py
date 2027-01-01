"""Pure declarative Energy ModuleManifest (lazy CallableRefs ONLY — zero FastAPI/worker imports)."""

from __future__ import annotations

from pathlib import Path

from energy.domain.catalog import (
    ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
    ENERGY_DELIVERY_WORKFLOW_ID_RULES,
    ENERGY_GROUP_SIGNAL_NAMES,
    ENERGY_REPLAY_WORKFLOW_NAME,
    ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
    ENERGY_WORKFLOW_CATALOG,
    ENERGY_WORKFLOW_PRESENTATION_RULES,
    default_energy_pipeline_specs,
)
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    EnergyConnectionCategory,
    UtilityTopic,
)
from energy.domain.orphan_rules import ENERGY_ORPHAN_CHECK_RULES
from energy.domain.policies.remote_disconnect import build_remote_disconnect_policy_descriptor
from energy.mappers.registry import ENERGY_SOURCE_ENTITY_MAPPINGS
from energy.use_cases.consumer_sync.slice import CONSUMER_SYNC_SLICE
from energy.use_cases.grid_topology_sync.slice import GRID_TOPOLOGY_SYNC_SLICE
from energy.use_cases.meter_asset_sync.slice import METER_ASSET_SYNC_SLICE
from energy.use_cases.obis_catalog.slice import OBIS_CATALOG_SLICE
from energy.use_cases.outage_detection.contracts import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from energy.use_cases.premise_sync.slice import PREMISE_SYNC_SLICE
from energy.use_cases.profile_read.slice import PROFILE_READ_SLICE
from energy.use_cases.remote_disconnection.contracts import (
    DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
    DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
    HES_COMMAND_RESPONSES_TRIGGER_NAME,
    REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
    REMOTE_DISCONNECT_WORKFLOW_NAME,
    SIGNAL_HES_COMMAND_RESULT,
)
from energy.use_cases.service_order_sync.slice import SERVICE_ORDER_SYNC_SLICE
from energy.use_cases.service_point_sync.slice import SERVICE_POINT_SYNC_SLICE
from energy.use_cases.work_order_sync.slice import WORK_ORDER_SYNC_SLICE
from runtime import (
    ActivityRegistrationSpec,
    CallableRef,
    ModuleManifest,
    ScopedPartialIndexOverlaySpec,
    StreamTriggerSpec,
    TenantTableOverlaySpec,
)
from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue

ENERGY_API_TITLE = "Integrena Energy Operations Cockpit API"

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "energy.domain.models",
    "energy.domain.rules",
    "energy.use_cases.outage_detection.contracts",
    "energy.use_cases.remote_disconnection.contracts",
    "energy.use_cases.bulk_ami_extract.contracts",
    "energy.use_cases.replay.contracts",
)

ENERGY_ALLOWED_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in EnergyConnectionCategory
)

ENERGY_STREAM_TRIGGERS: tuple[StreamTriggerSpec, ...] = (
    StreamTriggerSpec(
        trigger_name=OUTAGE_TELEMETRY_TRIGGER_NAME,
        topic=UtilityTopic.OUTAGES_REALTIME.value,
        consumer_group=DEFAULT_OUTAGE_CONSUMER_GROUP,
        dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
        direct_handler_factory=CallableRef(
            "energy.use_cases.outage_detection.wiring", "build_outage_stream_handler"
        ),
        max_batch_size=1000,
        max_batch_wait_ms=250,
    ),
    StreamTriggerSpec(
        trigger_name=REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
        topic=UtilityTopic.COMMANDS_INBOUND.value,
        consumer_group=DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
        workflow_type_name=REMOTE_DISCONNECT_WORKFLOW_NAME,
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.START_ASYNC,
    ),
    StreamTriggerSpec(
        trigger_name=HES_COMMAND_RESPONSES_TRIGGER_NAME,
        topic=UtilityTopic.HES_COMMAND_RESPONSES.value,
        consumer_group=DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
        workflow_type_name=REMOTE_DISCONNECT_WORKFLOW_NAME,
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name=SIGNAL_HES_COMMAND_RESULT,
        correlation_key_path="command_id",
        fallback_correlation_key_paths=("hes_command_id",),
        vendor_key_path="hes_vendor",
    ),
)

ENERGY_WORKFLOW_CLASSES: tuple[CallableRef, ...] = (
    CallableRef(
        "energy.use_cases.outage_detection.escalation_workflow", "OutageEscalationSweepWorkflow"
    ),
    CallableRef("energy.use_cases.remote_disconnection.workflow", "RemoteDisconnectBatchWorkflow"),
    CallableRef("energy.use_cases.bulk_ami_extract.workflow", "MdmHesExtractWorkflow"),
    CallableRef(
        "energy.use_cases.bulk_ami_extract.child_workflow", "HesVendorExtractChildWorkflow"
    ),
    CallableRef("energy.use_cases.replay.workflow", "ReplayWorkflow"),
)

ENERGY_ACTIVITY_REGISTRATIONS: tuple[ActivityRegistrationSpec, ...] = (
    ActivityRegistrationSpec(
        CallableRef("energy.use_cases.outage_detection.wiring", "build_activities"),
        name="outage_detection",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.use_cases.remote_disconnection.wiring", "build_activities"),
        name="remote_disconnection",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.use_cases.bulk_ami_extract.wiring", "build_activities"),
        name="bulk_ami_extract",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.use_cases.replay.wiring", "build_activities"),
        name="replay",
    ),
)

ENERGY_API_ROUTERS: tuple[CallableRef, ...] = (
    CallableRef("energy.use_cases.bulk_ami_extract.routes", "router"),
    CallableRef("energy.use_cases.bulk_ami_extract.batch_routes", "router"),
    CallableRef("energy.use_cases.remote_disconnection.routes", "router"),
    CallableRef("energy.use_cases.outage_detection.routes", "router"),
)

ENERGY_TENANT_OVERLAY_SPECS: tuple[TenantTableOverlaySpec, ...] = (
    TenantTableOverlaySpec(
        table_name="consumers",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="consumers",
                index_name="uq_consumers_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="consumers",
                index_name="uq_consumers_primary_account",
                columns=("account_number",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="meter_assets",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="meter_assets",
                index_name="uq_meter_assets_current_serial",
                columns=("meter_serial",),
                where_sql="is_current = true AND is_primary = true",
            ),
            ScopedPartialIndexOverlaySpec(
                table="meter_assets",
                index_name="uq_meter_assets_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql=(
                    "is_current = true AND source_connection_id IS NOT NULL "
                    "AND external_entity_id IS NOT NULL"
                ),
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="service_orders",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="service_orders",
                index_name="uq_service_orders_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="service_orders",
                index_name="uq_service_orders_primary_external",
                columns=("external_order_id",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="work_orders",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="work_orders",
                index_name="uq_work_orders_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="work_orders",
                index_name="uq_work_orders_primary_external",
                columns=("external_work_order_id",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="premises",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="premises",
                index_name="uq_premises_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="premises",
                index_name="uq_premises_primary_code",
                columns=("premise_code",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="service_points",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="service_points",
                index_name="uq_service_points_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="service_points",
                index_name="uq_service_points_primary_code",
                columns=("service_point_code",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="grid_topology",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="grid_topology",
                index_name="uq_grid_topology_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="grid_topology",
                index_name="uq_grid_topology_primary_sp_code",
                columns=("service_point_code",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
)


def build_module() -> ModuleManifest:
    """PEP 621 entry-point factory for ``integrena.modules``."""
    return ModuleManifest(
        name=ENERGY_MODULE_NAME,
        display_title=ENERGY_API_TITLE,
        source_entity_mappings=ENERGY_SOURCE_ENTITY_MAPPINGS,
        allowed_connection_categories=ENERGY_ALLOWED_CONNECTION_CATEGORIES,
        workflows=ENERGY_WORKFLOW_CATALOG,
        webhook_command_workflows=ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        stream_triggers=ENERGY_STREAM_TRIGGERS,
        pipeline_specs=default_energy_pipeline_specs(),
        policy_type_descriptors=(build_remote_disconnect_policy_descriptor(),),
        egress_connection_categories=frozenset({EnergyConnectionCategory.HES.value}),
        default_replay_workflow_name=ENERGY_REPLAY_WORKFLOW_NAME,
        default_connection_sync_workflow_name=ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
        api_routers=ENERGY_API_ROUTERS,
        api_providers_factory=CallableRef(
            "energy.data.read_models.providers", "build_energy_api_providers"
        ),
        replay_processors_factory=CallableRef(
            "energy.use_cases.replay.processors", "build_energy_replay_processors_from_host"
        ),
        entity_table_specs=ENERGY_ENTITY_TABLE_SPECS,
        orphan_check_rules=ENERGY_ORPHAN_CHECK_RULES,
        delivery_workflow_id_rules=ENERGY_DELIVERY_WORKFLOW_ID_RULES,
        workflow_presentation_rules=ENERGY_WORKFLOW_PRESENTATION_RULES,
        group_signal_names=ENERGY_GROUP_SIGNAL_NAMES,
        workflow_classes=ENERGY_WORKFLOW_CLASSES,
        activity_registrations=ENERGY_ACTIVITY_REGISTRATIONS,
        entity_ingestors_factory=CallableRef(
            "energy.data.ingestors", "build_energy_entity_ingestors"
        ),
        use_case_slices=(
            OBIS_CATALOG_SLICE,
            PROFILE_READ_SLICE,
            CONSUMER_SYNC_SLICE,
            PREMISE_SYNC_SLICE,
            SERVICE_POINT_SYNC_SLICE,
            METER_ASSET_SYNC_SLICE,
            GRID_TOPOLOGY_SYNC_SLICE,
            SERVICE_ORDER_SYNC_SLICE,
            WORK_ORDER_SYNC_SLICE,
        ),
        tenant_overlay_specs=ENERGY_TENANT_OVERLAY_SPECS,
        startup_validators=(
            CallableRef(
                "connectors.runtime.manifest_loader",
                "validate_connector_manifest_from_settings",
            ),
        ),
        tables_loader=CallableRef("energy.data.tables", "register_tables"),
        migrations_dir=Path(__file__).resolve().parent / "data" / "migrations",
    )


__all__ = [
    "ENERGY_ACTIVITY_REGISTRATIONS",
    "ENERGY_ALLOWED_CONNECTION_CATEGORIES",
    "ENERGY_API_ROUTERS",
    "ENERGY_API_TITLE",
    "ENERGY_MODULE_NAME",
    "ENERGY_PASSTHROUGH_MODULES",
    "ENERGY_SOURCE_ENTITY_MAPPINGS",
    "ENERGY_STREAM_TRIGGERS",
    "ENERGY_TENANT_OVERLAY_SPECS",
    "ENERGY_WORKFLOW_CLASSES",
    "build_module",
]
