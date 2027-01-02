"""Pure declarative Energy ModuleManifest (lazy CallableRefs ONLY — zero FastAPI/worker imports)."""

from __future__ import annotations

from pathlib import Path

from authz import PlatformCapability
from energy.domain.catalog import (
    ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
    ENERGY_DELIVERY_WORKFLOW_ID_RULES,
    ENERGY_GROUP_SIGNAL_NAMES,
    ENERGY_REPLAY_WORKFLOW_NAME,
    ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
    ENERGY_WORKFLOW_CATALOG,
    ENERGY_WORKFLOW_PRESENTATION_RULES,
    PROFILE_READ_INBOUND_HANDLER_KEY,
    PROFILE_READ_STREAM_CONSUMER_GROUP,
    PROFILE_READ_STREAM_DEFAULT_TOPIC,
    PROFILE_READ_STREAM_MAX_BATCH_BYTES,
    PROFILE_READ_STREAM_MAX_BATCH_SIZE,
    PROFILE_READ_STREAM_MAX_BATCH_WAIT_MS,
    PROFILE_READ_STREAM_TRIGGER_NAME,
    REMOTE_DISCONNECT_COMMANDS_CONSUMER_GROUP,
    REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
    REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
    REMOTE_DISCONNECT_RESPONSES_CONSUMER_GROUP,
    REMOTE_DISCONNECT_RESPONSES_TRIGGER_NAME,
    REMOTE_DISCONNECT_STREAM_MAX_BATCH_BYTES,
    REMOTE_DISCONNECT_STREAM_MAX_BATCH_SIZE,
    REMOTE_DISCONNECT_STREAM_MAX_BATCH_WAIT_MS,
    EnergyWorkflowType,
    default_energy_pipeline_specs,
)
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.entity_specs_obis import OBIS_CODES_SPEC
from energy.domain.entity_specs_profile import (
    PROFILE_READ_BATCHES_SPEC,
    PROFILE_READ_COMMANDS_SPEC,
)
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    EnergyConnectionCategory,
    EnergyEntity,
    MeterEventStatus,
    UtilityTopic,
)
from energy.domain.orphan_rules import ENERGY_ORPHAN_CHECK_RULES
from energy.domain.policies.profile_read import build_profile_read_policy_descriptor
from energy.domain.policies.remote_disconnect import build_remote_disconnect_policy_descriptor
from energy.domain.tenant_overlays import ENERGY_TENANT_OVERLAY_SPECS
from energy.mappers.registry import ENERGY_SOURCE_ENTITY_MAPPINGS
from energy.use_cases.outage_detection.contracts import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from runtime import (
    ActivityRegistrationSpec,
    ApiEndpointSpec,
    CallableRef,
    CorrelationExpirySpec,
    InboundHandlerSpec,
    ModuleManifest,
    StreamTriggerSpec,
)
from runtime.entity_specs import HealthKpiSpec, KpiAggregation
from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue

ENERGY_API_TITLE = "Integrena Energy Operations Cockpit API"

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "command_dispatch.chunk_planner",
    "energy.domain.models",
    "energy.domain.rules",
    "energy.use_cases.outage_detection.contracts",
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
        direct_handler_factory=CallableRef("energy.composition", "build_outage_stream_handler"),
        max_batch_size=1000,
        max_batch_wait_ms=250,
    ),
    StreamTriggerSpec(
        trigger_name=REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
        topic=UtilityTopic.COMMANDS_INBOUND.value,
        consumer_group=REMOTE_DISCONNECT_COMMANDS_CONSUMER_GROUP,
        workflow_type_name=EnergyWorkflowType.REMOTE_DISCONNECT.value,
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.START_ASYNC,
    ),
)

ENERGY_WORKFLOW_CLASSES: tuple[CallableRef, ...] = (
    CallableRef(
        "energy.use_cases.outage_detection.escalation_workflow", "OutageEscalationSweepWorkflow"
    ),
    CallableRef("energy.use_cases.bulk_ami_extract.workflow", "MdmHesExtractWorkflow"),
    CallableRef(
        "energy.use_cases.bulk_ami_extract.child_workflow", "HesVendorExtractChildWorkflow"
    ),
    CallableRef("energy.use_cases.replay.workflow", "ReplayWorkflow"),
)

ENERGY_ACTIVITY_REGISTRATIONS: tuple[ActivityRegistrationSpec, ...] = (
    ActivityRegistrationSpec(
        CallableRef("energy.composition", "build_outage_activities"),
        name="outage_detection",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.composition", "build_remote_disconnect_activities"),
        name="remote_disconnection",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.composition", "build_bulk_ami_extract_activities"),
        name="bulk_ami_extract",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.composition", "build_replay_activities"),
        name="replay",
    ),
    ActivityRegistrationSpec(
        CallableRef("energy.composition", "build_profile_read_activities"),
        name="profile_read",
    ),
)

ENERGY_API_ENDPOINTS: tuple[ApiEndpointSpec, ...] = (
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/extractions",
        handler=CallableRef("energy.use_cases.bulk_ami_extract.endpoints", "list_extractions"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="extraction_job",
        tag="extractions",
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/extractions/{job_id}",
        handler=CallableRef("energy.use_cases.bulk_ami_extract.endpoints", "get_extraction_detail"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="extraction_job",
        resource_id_param="job_id",
        tag="extractions",
    ),
    ApiEndpointSpec(
        method="POST",
        path="/api/v1/extractions/{job_id}/slices/{slice_id}/replay",
        handler=CallableRef(
            "energy.use_cases.bulk_ami_extract.endpoints", "replay_extraction_slice"
        ),
        capability=PlatformCapability.OPS_REPLAY_ADMIN.value,
        resource_type="extraction_slice",
        resource_id_param="slice_id",
        tag="extractions",
        success_status_code=202,
        parse_json_body=True,
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/batches",
        handler=CallableRef("energy.use_cases.bulk_ami_extract.batch_endpoints", "list_batches"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="batch_manifest",
        tag="batches",
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/batches/{batch_id}/raw-snippet",
        handler=CallableRef(
            "energy.use_cases.bulk_ami_extract.batch_endpoints", "get_batch_raw_snippet"
        ),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="batch_manifest",
        resource_id_param="batch_id",
        tag="batches",
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/batches/{batch_id}/quarantine",
        handler=CallableRef(
            "energy.use_cases.bulk_ami_extract.batch_endpoints", "get_batch_quarantine"
        ),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="quarantine_batch",
        resource_id_param="batch_id",
        tag="batches",
    ),
    ApiEndpointSpec(
        method="POST",
        path="/api/v1/batches/{batch_id}/quarantine/reprocess",
        handler=CallableRef(
            "energy.use_cases.bulk_ami_extract.batch_endpoints", "reprocess_batch_quarantine"
        ),
        capability=PlatformCapability.OPS_OPERATOR.value,
        resource_type="quarantine_batch",
        resource_id_param="batch_id",
        tag="batches",
        success_status_code=202,
        parse_json_body=True,
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/energy/command-batches",
        handler=CallableRef("energy.data.command_batches", "list_device_command_batches"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="device_command_batch",
        tag="energy-operations",
    ),
    ApiEndpointSpec(
        method="POST",
        path="/api/v1/energy/command-batches/{batch_id}/cancel",
        handler=CallableRef("energy.data.command_batches", "cancel_device_command_batch"),
        capability=PlatformCapability.OPS_OPERATOR.value,
        resource_type="device_command_batch",
        resource_id_param="batch_id",
        tag="energy-operations",
        parse_json_body=True,
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/meter-events",
        handler=CallableRef("energy.use_cases.outage_detection.endpoints", "list_meter_events"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="meter_event",
        tag="meter_events",
    ),
    ApiEndpointSpec(
        method="POST",
        path="/api/v1/cmd/bulk/profile/async",
        handler=CallableRef(
            "energy.data.command_intake",
            "submit_bulk_profile_read",
        ),
        capability=PlatformCapability.OPS_OPERATOR.value,
        resource_type="profile_read_batch",
        tag="profile-reads",
        success_status_code=202,
        parse_json_body=True,
        raw_body_error_passthrough=True,
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/obis-codes",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "list_obis_codes"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="obis_code_definition",
        tag="obis-codes",
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/obis-codes/explain",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "explain_obis_code"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="obis_code_definition",
        tag="obis-codes",
    ),
    ApiEndpointSpec(
        method="GET",
        path="/api/v1/obis-codes/{definition_id}",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "get_obis_code"),
        capability=PlatformCapability.OPS_VIEWER.value,
        resource_type="obis_code_definition",
        resource_id_param="definition_id",
        tag="obis-codes",
    ),
    ApiEndpointSpec(
        method="POST",
        path="/api/v1/obis-codes",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "create_obis_code"),
        capability=PlatformCapability.OPS_OPERATOR.value,
        resource_type="obis_code_definition",
        tag="obis-codes",
        success_status_code=201,
        parse_json_body=True,
    ),
    ApiEndpointSpec(
        method="PUT",
        path="/api/v1/obis-codes/{definition_id}",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "update_obis_code"),
        capability=PlatformCapability.OPS_OPERATOR.value,
        resource_type="obis_code_definition",
        resource_id_param="definition_id",
        tag="obis-codes",
        parse_json_body=True,
    ),
    ApiEndpointSpec(
        method="DELETE",
        path="/api/v1/obis-codes/{definition_id}",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "delete_obis_code"),
        capability=PlatformCapability.OPS_REPLAY_ADMIN.value,
        resource_type="obis_code_definition",
        resource_id_param="definition_id",
        tag="obis-codes",
    ),
    ApiEndpointSpec(
        method="POST",
        path="/api/v1/obis-codes/import",
        handler=CallableRef("energy.use_cases.obis_catalog.endpoints", "import_obis_codes"),
        capability=PlatformCapability.OPS_OPERATOR.value,
        resource_type="obis_code_definition",
        tag="obis-codes",
        parse_json_body=True,
    ),
)

ENERGY_SYNCABLE_ENTITY_FACTORIES: tuple[CallableRef, ...] = (
    CallableRef("energy.use_cases.entity_sync.consumer", "build_consumer_sync_adapter"),
    CallableRef("energy.use_cases.entity_sync.premise", "build_premise_sync_adapter"),
    CallableRef("energy.use_cases.entity_sync.service_point", "build_service_point_sync_adapter"),
    CallableRef("energy.use_cases.entity_sync.meter_asset", "build_meter_asset_sync_adapter"),
    CallableRef("energy.use_cases.entity_sync.grid_topology", "build_grid_topology_sync_adapter"),
    CallableRef("energy.use_cases.entity_sync.service_order", "build_service_order_sync_adapter"),
    CallableRef("energy.use_cases.entity_sync.work_order", "build_work_order_sync_adapter"),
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
        policy_type_descriptors=(
            build_remote_disconnect_policy_descriptor(),
            build_profile_read_policy_descriptor(),
        ),
        egress_connection_categories=frozenset({EnergyConnectionCategory.HES.value}),
        default_replay_workflow_name=ENERGY_REPLAY_WORKFLOW_NAME,
        default_connection_sync_workflow_name=ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
        api_endpoints=ENERGY_API_ENDPOINTS,
        api_providers_factory=CallableRef("energy.data.api_state", "build_energy_api_providers"),
        replay_processors_factory=CallableRef(
            "energy.use_cases.replay.processors", "build_energy_replay_processors_from_host"
        ),
        entity_table_specs=(
            *ENERGY_ENTITY_TABLE_SPECS,
            OBIS_CODES_SPEC,
            PROFILE_READ_BATCHES_SPEC,
            PROFILE_READ_COMMANDS_SPEC,
        ),
        orphan_check_rules=ENERGY_ORPHAN_CHECK_RULES,
        health_kpi_specs=(
            HealthKpiSpec(
                key="open_meter_events",
                label="Open Meter Events",
                entity_key=EnergyEntity.METER_EVENT.explorer_key,
                aggregation=KpiAggregation.COUNT,
                filter_column="status",
                filter_values=(MeterEventStatus.OPEN.value,),
                severity_threshold=1,
            ),
            HealthKpiSpec(
                key="escalated_meter_events",
                label="Escalated Outages",
                entity_key=EnergyEntity.METER_EVENT.explorer_key,
                aggregation=KpiAggregation.COUNT,
                filter_column="status",
                filter_values=(MeterEventStatus.ESCALATED.value,),
                severity_threshold=1,
            ),
        ),
        delivery_workflow_id_rules=ENERGY_DELIVERY_WORKFLOW_ID_RULES,
        workflow_presentation_rules=ENERGY_WORKFLOW_PRESENTATION_RULES,
        group_signal_names=ENERGY_GROUP_SIGNAL_NAMES,
        workflow_classes=ENERGY_WORKFLOW_CLASSES,
        workflow_packages=(
            "energy.use_cases.profile_read",
            "energy.use_cases.remote_disconnection",
        ),
        activity_registrations=ENERGY_ACTIVITY_REGISTRATIONS,
        inbound_handlers=(
            InboundHandlerSpec(
                handler_key=PROFILE_READ_INBOUND_HANDLER_KEY,
                factory=CallableRef("energy.composition", "build_profile_read_inbound_binding"),
                stream_trigger_name=PROFILE_READ_STREAM_TRIGGER_NAME,
                stream_topic=PROFILE_READ_STREAM_DEFAULT_TOPIC,
                stream_consumer_group=PROFILE_READ_STREAM_CONSUMER_GROUP,
                max_batch_size=PROFILE_READ_STREAM_MAX_BATCH_SIZE,
                max_batch_wait_ms=PROFILE_READ_STREAM_MAX_BATCH_WAIT_MS,
                max_batch_bytes=PROFILE_READ_STREAM_MAX_BATCH_BYTES,
            ),
            InboundHandlerSpec(
                handler_key=REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
                factory=CallableRef(
                    "energy.composition", "build_remote_disconnect_inbound_binding"
                ),
                stream_trigger_name=REMOTE_DISCONNECT_RESPONSES_TRIGGER_NAME,
                stream_topic=UtilityTopic.HES_COMMAND_RESPONSES.value,
                stream_consumer_group=REMOTE_DISCONNECT_RESPONSES_CONSUMER_GROUP,
                max_batch_size=REMOTE_DISCONNECT_STREAM_MAX_BATCH_SIZE,
                max_batch_wait_ms=REMOTE_DISCONNECT_STREAM_MAX_BATCH_WAIT_MS,
                max_batch_bytes=REMOTE_DISCONNECT_STREAM_MAX_BATCH_BYTES,
            ),
        ),
        correlation_expiry_handlers=(
            CorrelationExpirySpec(
                module_name=ENERGY_MODULE_NAME,
                factory=CallableRef("energy.composition", "build_energy_expiry_handler"),
            ),
        ),
        entity_ingestors_factory=CallableRef(
            "energy.data.ingestors", "build_energy_entity_ingestors"
        ),
        syncable_entity_factories=ENERGY_SYNCABLE_ENTITY_FACTORIES,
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
    "ENERGY_API_ENDPOINTS",
    "ENERGY_API_TITLE",
    "ENERGY_MODULE_NAME",
    "ENERGY_PASSTHROUGH_MODULES",
    "ENERGY_SOURCE_ENTITY_MAPPINGS",
    "ENERGY_STREAM_TRIGGERS",
    "ENERGY_TENANT_OVERLAY_SPECS",
    "ENERGY_WORKFLOW_CLASSES",
    "build_module",
]
