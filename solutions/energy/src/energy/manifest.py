"""Pure declarative Energy ModuleManifest (lazy CallableRefs ONLY — zero FastAPI/worker imports)."""

from __future__ import annotations

from pathlib import Path
from types import MappingProxyType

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
    ConnectionCategory,
    DataExplorerEntityKey,
    DeliverySourceRefType,
    UtilityTopic,
)
from energy.domain.orphan_rules import ENERGY_ORPHAN_CHECK_RULES
from energy.domain.policies.remote_disconnect import build_remote_disconnect_policy_descriptor
from energy.mappers.registry import ENERGY_SOURCE_ENTITY_MAPPINGS
from energy.use_cases.obis_catalog.slice import OBIS_CATALOG_SLICE
from energy.use_cases.outage_detection.contracts import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from energy.use_cases.remote_disconnection.contracts import (
    DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
    DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
    HES_COMMAND_RESPONSES_TRIGGER_NAME,
    REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
    REMOTE_DISCONNECT_WORKFLOW_NAME,
    SIGNAL_HES_COMMAND_RESULT,
)
from runtime import (
    ActivityRegistrationSpec,
    CallableRef,
    ModuleManifest,
    StreamTriggerSpec,
)
from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue

ENERGY_API_TITLE = "Integrena Energy Operations Cockpit API"

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "energy.domain.models",
    "energy.domain.rules",
    "temporal.parent_wait",
    "energy.use_cases.outage_detection.contracts",
    "energy.use_cases.remote_disconnection.contracts",
    "energy.use_cases.bulk_ami_extract.contracts",
    "energy.use_cases.master_data_sync.contracts",
    "energy.use_cases.replay.contracts",
)

ENERGY_ALLOWED_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in ConnectionCategory
)

ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES: frozenset[str] = frozenset(
    {
        DeliverySourceRefType.BATCH.value,
        DeliverySourceRefType.EXTRACTION_SLICE.value,
        DeliverySourceRefType.METER_EVENT.value,
        DeliverySourceRefType.METER_EVENT_CLUSTER.value,
    }
)

ENERGY_STREAM_TRIGGERS: tuple[StreamTriggerSpec, ...] = (
    StreamTriggerSpec(
        trigger_name=OUTAGE_TELEMETRY_TRIGGER_NAME,
        topic=UtilityTopic.OUTAGES_REALTIME.value,
        consumer_group=DEFAULT_OUTAGE_CONSUMER_GROUP,
        workflow_type_name="energy.OutageBatchWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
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
    CallableRef("energy.use_cases.outage_detection.workflow", "OutageBatchWorkflow"),
    CallableRef(
        "energy.use_cases.outage_detection.escalation_workflow", "OutageEscalationSweepWorkflow"
    ),
    CallableRef("energy.use_cases.remote_disconnection.workflow", "RemoteDisconnectBatchWorkflow"),
    CallableRef("energy.use_cases.bulk_ami_extract.workflow", "MdmHesExtractWorkflow"),
    CallableRef(
        "energy.use_cases.bulk_ami_extract.child_workflow", "HesVendorExtractChildWorkflow"
    ),
    CallableRef(
        "energy.use_cases.master_data_sync.workflows.connection_entity_sync",
        "ConnectionEntitySyncWorkflow",
    ),
    CallableRef(
        "energy.use_cases.master_data_sync.workflows.meter_asset_sync", "MeterAssetSyncWorkflow"
    ),
    CallableRef(
        "energy.use_cases.master_data_sync.workflows.service_order_sync", "ServiceOrderSyncWorkflow"
    ),
    CallableRef(
        "energy.use_cases.master_data_sync.workflows.work_order_sync", "WorkOrderSyncWorkflow"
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
        CallableRef("energy.use_cases.master_data_sync.wiring", "build_activities"),
        name="master_data_sync",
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


def build_module() -> ModuleManifest:
    """PEP 621 entry-point factory for ``integrena.modules``."""
    return ModuleManifest(
        name=ENERGY_MODULE_NAME,
        display_title=ENERGY_API_TITLE,
        source_entity_mappings=ENERGY_SOURCE_ENTITY_MAPPINGS,
        allowed_connection_categories=ENERGY_ALLOWED_CONNECTION_CATEGORIES,
        non_pii_delivery_source_ref_types=ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES,
        workflows=ENERGY_WORKFLOW_CATALOG,
        webhook_command_workflows=ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        stream_triggers=ENERGY_STREAM_TRIGGERS,
        pipeline_specs=default_energy_pipeline_specs(),
        policy_type_descriptors=(build_remote_disconnect_policy_descriptor(),),
        egress_connection_categories=frozenset({ConnectionCategory.HES.value}),
        notification_link_templates=MappingProxyType(
            {
                "energy.outage.escalated": (
                    f"/explorer?entityKey={DataExplorerEntityKey.METER_EVENTS.value}"
                    "&q={cluster_ref}"
                )
            }
        ),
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
        use_case_slices=(OBIS_CATALOG_SLICE,),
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
    "ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES",
    "ENERGY_PASSTHROUGH_MODULES",
    "ENERGY_SOURCE_ENTITY_MAPPINGS",
    "ENERGY_STREAM_TRIGGERS",
    "ENERGY_WORKFLOW_CLASSES",
    "build_module",
]
