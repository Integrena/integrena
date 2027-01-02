"""Declarative Energy workflow catalog and pipeline graph specifications (zero FastAPI/worker deps)."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType

from connections import (
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageMetricKind,
    PipelineStageMetricSpec,
    PipelineStageNode,
)
from energy.domain.entity_specs_ops import EnergyFilterParam
from energy.domain.models import (
    PROFILE_READ_WORKFLOW_ID_PREFIX,
    EnergyEntity,
    MeterEventCategory,
    ProfileCommandDestination,
    ProfileReadName,
)
from entity_sync import WORKFLOW_CONNECTION_ENTITY_SYNC, build_entity_sync_workflow_entry
from runtime.entity_specs import DeliveryWorkflowIdRule, WorkflowPrefixPresentationRule
from temporal.contracts import (
    WorkflowBulkViewKind,
    WorkflowCatalogEntryDto,
    WorkflowEntityFilterDto,
    WorkflowPipelineStages,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

ENERGY_REPLAY_WORKFLOW_NAME = "energy.ReplayWorkflow"
ENERGY_CONNECTION_SYNC_WORKFLOW_NAME = WORKFLOW_CONNECTION_ENTITY_SYNC


class EnergyWorkflowType(StrEnum):
    """Single-source canonical workflow type identifiers for Energy solution workflows."""

    INSTANTANEOUS_HESDB_PROFILE_READ = "energy.InstantaneousHesdbProfileReadWorkflow"
    INSTANTANEOUS_HESDB_PROFILE_RESPONSE = "energy.InstantaneousHesdbProfileResponseWorkflow"
    INSTANTANEOUS_METER_PROFILE_READ = "energy.InstantaneousMeterProfileReadWorkflow"
    INSTANTANEOUS_METER_PROFILE_RESPONSE = "energy.InstantaneousMeterProfileResponseWorkflow"
    DAILY_LOAD_HESDB_PROFILE_READ = "energy.DailyLoadHesdbProfileReadWorkflow"
    DAILY_LOAD_HESDB_PROFILE_RESPONSE = "energy.DailyLoadHesdbProfileResponseWorkflow"
    DAILY_LOAD_METER_PROFILE_READ = "energy.DailyLoadMeterProfileReadWorkflow"
    DAILY_LOAD_METER_PROFILE_RESPONSE = "energy.DailyLoadMeterProfileResponseWorkflow"
    DELTA_LOAD_HESDB_PROFILE_READ = "energy.DeltaLoadHesdbProfileReadWorkflow"
    DELTA_LOAD_HESDB_PROFILE_RESPONSE = "energy.DeltaLoadHesdbProfileResponseWorkflow"
    DELTA_LOAD_METER_PROFILE_READ = "energy.DeltaLoadMeterProfileReadWorkflow"
    DELTA_LOAD_METER_PROFILE_RESPONSE = "energy.DeltaLoadMeterProfileResponseWorkflow"
    BILLING_HESDB_PROFILE_READ = "energy.BillingHesdbProfileReadWorkflow"
    BILLING_HESDB_PROFILE_RESPONSE = "energy.BillingHesdbProfileResponseWorkflow"
    BILLING_METER_PROFILE_READ = "energy.BillingMeterProfileReadWorkflow"
    BILLING_METER_PROFILE_RESPONSE = "energy.BillingMeterProfileResponseWorkflow"
    MDM_HES_EXTRACT = "energy.MdmHesExtractWorkflow"
    MDM_HES_EXTRACT_RESPONSE = "energy.MdmHesExtractResponseWorkflow"
    REMOTE_DISCONNECT = "energy.RemoteDisconnectWorkflow"
    REMOTE_DISCONNECT_RESPONSE = "energy.RemoteDisconnectResponseWorkflow"
    OUTAGE_ESCALATION_SWEEP = "energy.OutageEscalationSweepWorkflow"
    CONSUMER_SYNC = "energy.ConsumerSyncWorkflow"
    PREMISE_SYNC = "energy.PremiseSyncWorkflow"
    SERVICE_POINT_SYNC = "energy.ServicePointSyncWorkflow"
    METER_ASSET_SYNC = "energy.MeterAssetSyncWorkflow"
    GRID_TOPOLOGY_SYNC = "energy.GridTopologySyncWorkflow"
    SERVICE_ORDER_SYNC = "energy.ServiceOrderSyncWorkflow"
    WORK_ORDER_SYNC = "energy.WorkOrderSyncWorkflow"


PROFILE_READ_INBOUND_HANDLER_KEY = "energy.profile_read.response"
PROFILE_READ_INBOUND_EVENT_TYPE = "energy.profile_read.response"
PROFILE_READ_STREAM_TRIGGER_NAME = "energy_profile_read_responses"
PROFILE_READ_STREAM_DEFAULT_TOPIC = "hes.profile_read.responses"
PROFILE_READ_STREAM_CONSUMER_GROUP = "integrena.energy.profile_read.responses"
PROFILE_READ_STREAM_MAX_BATCH_SIZE = 2_000
PROFILE_READ_STREAM_MAX_BATCH_BYTES = 4 * 1024 * 1024
PROFILE_READ_STREAM_MAX_BATCH_WAIT_MS = 100

REMOTE_DISCONNECT_INBOUND_HANDLER_KEY = "energy.remote_disconnect.response"
REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME = "remote_disconnect_commands"
REMOTE_DISCONNECT_RESPONSES_TRIGGER_NAME = "energy_remote_disconnect_responses"
REMOTE_DISCONNECT_COMMANDS_CONSUMER_GROUP = "integrena-remote-disconnect-commands"
REMOTE_DISCONNECT_RESPONSES_CONSUMER_GROUP = "integrena.energy.remote_disconnect.responses"
REMOTE_DISCONNECT_STREAM_MAX_BATCH_SIZE = 1_000
REMOTE_DISCONNECT_STREAM_MAX_BATCH_BYTES = 4 * 1024 * 1024
REMOTE_DISCONNECT_STREAM_MAX_BATCH_WAIT_MS = 150
REMOTE_DISCONNECT_SIGNAL_CANCEL_BATCH = "cancel_batch"
ENERGY_HES_COMMANDS_TOPIC_PREFIX = "energy.hes.commands"
ENERGY_MDM_RESULT_TOPIC = "energy.mdm.command_results"

OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY = "energy.outage_telemetry"
OUTAGE_TELEMETRY_INBOUND_EVENT_TYPE = "energy.outage.last_gasp"
OUTAGE_TELEMETRY_TRIGGER_NAME = "outage_telemetry"
DEFAULT_OUTAGE_CONSUMER_GROUP = "integrena-outage-telemetry-workers"
ENERGY_OMS_INCIDENTS_PATH = "/oms/v1/outages"
ENERGY_OMS_DEFAULT_VENDOR = "utility_oms"
ENERGY_OMS_PATH_CONFIG_KEY = "outages_path"
ENERGY_OMS_VENDOR_PATHS: Mapping[str, str] = MappingProxyType(
    {
        ENERGY_OMS_DEFAULT_VENDOR: ENERGY_OMS_INCIDENTS_PATH,
        "oms": ENERGY_OMS_INCIDENTS_PATH,
        "oms_core": ENERGY_OMS_INCIDENTS_PATH,
    }
)

PROFILE_READ_WORKFLOW_BY_USE_CASE: Mapping[
    tuple[ProfileReadName, ProfileCommandDestination], str
] = MappingProxyType(
    {
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.INSTANTANEOUS_HESDB_PROFILE_READ.value,
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.INSTANTANEOUS_METER_PROFILE_READ.value,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.DAILY_LOAD_HESDB_PROFILE_READ.value,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.DAILY_LOAD_METER_PROFILE_READ.value,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.DELTA_LOAD_HESDB_PROFILE_READ.value,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.DELTA_LOAD_METER_PROFILE_READ.value,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.BILLING_HESDB_PROFILE_READ.value,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.BILLING_METER_PROFILE_READ.value,
    }
)

PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE: Mapping[
    tuple[ProfileReadName, ProfileCommandDestination], str
] = MappingProxyType(
    {
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.INSTANTANEOUS_HESDB_PROFILE_RESPONSE.value,
        (
            ProfileReadName.INSTANTANEOUS_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.INSTANTANEOUS_METER_PROFILE_RESPONSE.value,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.DAILY_LOAD_HESDB_PROFILE_RESPONSE.value,
        (
            ProfileReadName.DAILY_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.DAILY_LOAD_METER_PROFILE_RESPONSE.value,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.DELTA_LOAD_HESDB_PROFILE_RESPONSE.value,
        (
            ProfileReadName.DELTA_LOAD_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.DELTA_LOAD_METER_PROFILE_RESPONSE.value,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.HESDB,
        ): EnergyWorkflowType.BILLING_HESDB_PROFILE_RESPONSE.value,
        (
            ProfileReadName.BILLING_PROFILE,
            ProfileCommandDestination.METER,
        ): EnergyWorkflowType.BILLING_METER_PROFILE_RESPONSE.value,
    }
)

PROFILE_READ_INBOUND_RESPONSE_WORKFLOWS: frozenset[str] = frozenset(
    PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE.values()
)


def resolve_profile_read_workflow_name(
    profile_name: ProfileReadName, destination: ProfileCommandDestination
) -> str:
    """Resolve the Temporal send workflow name for a (profile_name, destination) pair."""
    return PROFILE_READ_WORKFLOW_BY_USE_CASE[(profile_name, destination)]


def resolve_profile_read_response_workflow_name(
    profile_name: ProfileReadName, destination: ProfileCommandDestination
) -> str:
    """Resolve the Temporal inbound response workflow name for a (profile_name, destination)."""
    return PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE[(profile_name, destination)]


_PROFILE_INBOUND_TRIGGER_KINDS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.STREAM,
    WorkflowTriggerKind.API,
)
_PROFILE_FLOW_GROUPS: tuple[tuple[str, str, ProfileReadName, ProfileCommandDestination], ...] = (
    (
        "profile-read-instantaneous-hesdb",
        "Instantaneous Profile Read (HESDB)",
        ProfileReadName.INSTANTANEOUS_PROFILE,
        ProfileCommandDestination.HESDB,
    ),
    (
        "profile-read-instantaneous-meter",
        "Instantaneous Profile Read (Meter)",
        ProfileReadName.INSTANTANEOUS_PROFILE,
        ProfileCommandDestination.METER,
    ),
    (
        "profile-read-daily-load-hesdb",
        "Daily Load Profile Read (HESDB)",
        ProfileReadName.DAILY_LOAD_PROFILE,
        ProfileCommandDestination.HESDB,
    ),
    (
        "profile-read-daily-load-meter",
        "Daily Load Profile Read (Meter)",
        ProfileReadName.DAILY_LOAD_PROFILE,
        ProfileCommandDestination.METER,
    ),
    (
        "profile-read-delta-load-hesdb",
        "Delta Load Profile Read (HESDB)",
        ProfileReadName.DELTA_LOAD_PROFILE,
        ProfileCommandDestination.HESDB,
    ),
    (
        "profile-read-delta-load-meter",
        "Delta Load Profile Read (Meter)",
        ProfileReadName.DELTA_LOAD_PROFILE,
        ProfileCommandDestination.METER,
    ),
    (
        "profile-read-billing-hesdb",
        "Billing Profile Read (HESDB)",
        ProfileReadName.BILLING_PROFILE,
        ProfileCommandDestination.HESDB,
    ),
    (
        "profile-read-billing-meter",
        "Billing Profile Read (Meter)",
        ProfileReadName.BILLING_PROFILE,
        ProfileCommandDestination.METER,
    ),
)


def _build_profile_read_catalog_entries() -> tuple[WorkflowCatalogEntryDto, ...]:
    entries: list[WorkflowCatalogEntryDto] = []
    for gkey, glabel, pname, dest in _PROFILE_FLOW_GROUPS:
        disp_wf = resolve_profile_read_workflow_name(pname, dest)
        resp_wf = resolve_profile_read_response_workflow_name(pname, dest)
        entries.extend(
            (
                WorkflowCatalogEntryDto(
                    workflow_type=disp_wf,
                    display_name=f"{glabel} · Send to HES",
                    tags=("ami",),
                    trigger_kind=WorkflowTriggerKind.API,
                    task_queue=WorkflowTaskQueue.DEFAULT.value,
                    description=(
                        f"Dispatches {glabel} commands to HES, archives Sync ACK to Bronze, "
                        "and registers outbound correlation links."
                    ),
                    contains_pii=False,
                    flow_group_key=gkey,
                    flow_group_label=glabel,
                    step_order=1,
                ),
                WorkflowCatalogEntryDto(
                    workflow_type=resp_wf,
                    display_name=f"{glabel} · Receive from HES",
                    tags=("ami",),
                    trigger_kind=WorkflowTriggerKind.WEBHOOK,
                    trigger_kinds=_PROFILE_INBOUND_TRIGGER_KINDS,
                    task_queue=WorkflowTaskQueue.DEFAULT.value,
                    description=(
                        f"Processes inbound {glabel} payloads from HES (Webhook, Kafka, or API), "
                        "normalizes OBIS registers, and publishes canonical readings to MDM."
                    ),
                    contains_pii=False,
                    flow_group_key=gkey,
                    flow_group_label=glabel,
                    parent_workflow_type=disp_wf,
                    step_order=2,
                ),
            )
        )
    return tuple(entries)


PROFILE_READ_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    _build_profile_read_catalog_entries()
)

ENTITY_SYNC_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.CONSUMER_SYNC.value,
        display_name="Consumer Sync",
        entity_key=EnergyEntity.CONSUMER.explorer_key,
        description="Syncs Consumer records across connected utility applications.",
        contains_pii=True,
    ),
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.PREMISE_SYNC.value,
        display_name="Premise Sync",
        entity_key=EnergyEntity.PREMISE.explorer_key,
        description="Syncs physical Premise location records across connected utility applications.",
        contains_pii=True,
    ),
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.SERVICE_POINT_SYNC.value,
        display_name="Service Point Sync",
        entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
        description="Syncs Service Point delivery records across connected utility applications.",
    ),
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.METER_ASSET_SYNC.value,
        display_name="Meter Asset Sync",
        entity_key=EnergyEntity.METER_ASSET.explorer_key,
        description="Syncs Meter Asset lifecycle records across connected utility applications.",
    ),
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.GRID_TOPOLOGY_SYNC.value,
        display_name="Grid Topology Sync",
        entity_key=EnergyEntity.GRID_TOPOLOGY.explorer_key,
        description=(
            "Syncs GIS electrical network topology (Substation, Feeder, Transformer) "
            "across utility apps."
        ),
    ),
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.SERVICE_ORDER_SYNC.value,
        display_name="Service Order Sync",
        entity_key=EnergyEntity.SERVICE_ORDER.explorer_key,
        description="Syncs connect/disconnect Service Orders across connected utility applications.",
    ),
    build_entity_sync_workflow_entry(
        workflow_type=EnergyWorkflowType.WORK_ORDER_SYNC.value,
        display_name="Work Order Sync",
        entity_key=EnergyEntity.WORK_ORDER.explorer_key,
        description="Syncs field maintenance Work Orders across connected utility applications.",
    ),
)


ENERGY_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    *PROFILE_READ_WORKFLOW_CATALOG,
    *ENTITY_SYNC_WORKFLOW_CATALOG,
    WorkflowCatalogEntryDto(
        workflow_type="energy.OutageEscalationSweepWorkflow",
        display_name="Overdue Outage Escalation",
        tags=("outage",),
        entity_keys=(EnergyEntity.METER_EVENT.explorer_key,),
        entity_filters=(
            WorkflowEntityFilterDto(
                EnergyEntity.METER_EVENT.explorer_key,
                EnergyFilterParam.EVENT_CATEGORY.value,
                MeterEventCategory.OUTAGE.value,
            ),
        ),
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue=WorkflowTaskQueue.CRITICAL.value,
        pipeline_stages=WorkflowPipelineStages.PROCESS_OUTBOUND,
        description=(
            "Sweeps overdue open outages and escalates unresolved feeder or transformer incidents."
        ),
        contains_pii=False,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT.value,
        display_name="Bulk Historical Interval Export (HES → MDM) · Send to HES",
        tags=("ami",),
        entity_keys=(EnergyEntity.INTERVAL_READINGS.explorer_key,),
        bulk_view=WorkflowBulkViewKind.BULK_EXTRACTIONS,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Plans multi-HES historical interval extraction slices, registers outbound "
            "WorkflowLinks, and dispatches per-HES slice requests."
        ),
        contains_pii=False,
        flow_group_key="bulk-historical-interval-export",
        flow_group_label="Bulk Historical Interval Export (HES → MDM)",
        step_order=1,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
        display_name="Bulk Historical Interval Export (HES → MDM) · Receive from HES",
        tags=("ami",),
        entity_keys=(EnergyEntity.INTERVAL_READINGS.explorer_key,),
        bulk_view=WorkflowBulkViewKind.BULK_EXTRACTIONS,
        trigger_kind=WorkflowTriggerKind.STREAM,
        trigger_kinds=_PROFILE_INBOUND_TRIGGER_KINDS,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Receives asynchronous HES interval extraction batches (SFTP/S3 file or Kafka stream), "
            "correlates to Step 1 via WorkflowLink, and delivers validated Silver slices to MDM."
        ),
        contains_pii=False,
        flow_group_key="bulk-historical-interval-export",
        flow_group_label="Bulk Historical Interval Export (HES → MDM)",
        step_order=2,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=EnergyWorkflowType.REMOTE_DISCONNECT.value,
        display_name="Remote Meter Disconnection (CIS → HES) · Send to HES",
        tags=("credit",),
        trigger_kind=WorkflowTriggerKind.API,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Evaluates regulatory windows, Happy Hours, holidays, moratoriums, life-support safety, "
            "and live CIS billing before dispatching remote disconnects to HES and registering "
            "outbound correlation links."
        ),
        contains_pii=True,
        flow_group_key="remote-meter-disconnection",
        flow_group_label="Remote Meter Disconnection (CIS → HES)",
        step_order=1,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=EnergyWorkflowType.REMOTE_DISCONNECT_RESPONSE.value,
        display_name="Remote Meter Disconnection (CIS → HES) · Receive from HES",
        tags=("credit",),
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        trigger_kinds=_PROFILE_INBOUND_TRIGGER_KINDS,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Processes asynchronous HES remote disconnect confirmations (Webhook, Kafka, or API), "
            "correlates to Step 1 via WorkflowLink, and delivers canonical results to MDM/CIS."
        ),
        contains_pii=False,
        flow_group_key="remote-meter-disconnection",
        flow_group_label="Remote Meter Disconnection (CIS → HES)",
        parent_workflow_type=EnergyWorkflowType.REMOTE_DISCONNECT.value,
        step_order=2,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
        display_name="Connection Entity Sync",
        tags=("master-data",),
        entity_keys=(
            EnergyEntity.CONSUMER.explorer_key,
            EnergyEntity.PREMISE.explorer_key,
            EnergyEntity.SERVICE_POINT.explorer_key,
            EnergyEntity.METER_ASSET.explorer_key,
            EnergyEntity.GRID_TOPOLOGY.explorer_key,
            EnergyEntity.SERVICE_ORDER.explorer_key,
            EnergyEntity.WORK_ORDER.explorer_key,
        ),
        bulk_view=WorkflowBulkViewKind.INGEST_BATCHES,
        pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS,
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Syncs canonical entities (Consumers, Premises, Meters, Topology, Orders) from "
            "configured utility connections."
        ),
        is_system=True,
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=ENERGY_REPLAY_WORKFLOW_NAME,
        display_name="Pipeline Stage Replay",
        tags=("replay",),
        bulk_view=WorkflowBulkViewKind.INGEST_BATCHES,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Executes audited replay of failed deliveries, quarantined rows, or extraction slices."
        ),
        is_system=True,
        contains_pii=True,
    ),
)

ENERGY_WEBHOOK_COMMAND_WORKFLOWS: frozenset[str] = frozenset(
    {
        EnergyWorkflowType.REMOTE_DISCONNECT.value,
        EnergyWorkflowType.REMOTE_DISCONNECT_RESPONSE.value,
        *PROFILE_READ_INBOUND_RESPONSE_WORKFLOWS,
    }
)

ENERGY_GROUP_SIGNAL_NAMES: frozenset[str] = frozenset(
    {
        "payment_cleared",
        "payment_received",
        "account_payment_posted",
    }
)

ENERGY_DELIVERY_WORKFLOW_ID_RULES: tuple[DeliveryWorkflowIdRule, ...] = (
    DeliveryWorkflowIdRule(
        entity_types=frozenset(
            {
                EnergyEntity.METER_EVENT.value,
                EnergyEntity.METER_EVENT_CLUSTER.value,
            }
        ),
        direct_correlation_prefixes=(
            "outage-esc:",
            "outage-escalation-sweep:",
            "sched:",
            "cmd:",
            "sync:",
            "replay:",
            "wf-replay-",
            "wf-slice-replay-",
            "wf-quarantine-reprocess-",
            "mdm-extract:",
        ),
        direct_idempotency_prefixes=("oms:esc:",),
        fallback_correlation_prefix=None,
    ),
    DeliveryWorkflowIdRule(
        entity_types=frozenset({EnergyEntity.PROFILE_READ_COMMAND.value}),
        direct_correlation_prefixes=(PROFILE_READ_WORKFLOW_ID_PREFIX, "cmd:"),
    ),
)

ENERGY_WORKFLOW_PRESENTATION_RULES: tuple[WorkflowPrefixPresentationRule, ...] = (
    WorkflowPrefixPresentationRule(
        prefix="outage-esc:",
        trigger_label="Scheduled",
        target_template="Feeder {suffix}",
        omit_target_if_empty=True,
    ),
    WorkflowPrefixPresentationRule(
        prefix="cmd-remote_disconnect_commands-",
        trigger_label="Stream",
        target_template="energy.commands.inbound · Batch {suffix}",
        max_suffix_length=10,
    ),
    WorkflowPrefixPresentationRule(
        prefix="mdm-extract:",
        trigger_label="On-Demand",
        target_template="Correlation {suffix}",
    ),
    WorkflowPrefixPresentationRule(
        prefix="wf-slice-replay-",
        tags=("replay",),
        trigger_label="Manual (Audited)",
        use_full_workflow_id=True,
    ),
    WorkflowPrefixPresentationRule(
        prefix="wf-quarantine-reprocess-",
        tags=("replay",),
        trigger_label="Manual (Audited)",
        use_full_workflow_id=True,
    ),
    WorkflowPrefixPresentationRule(
        prefix=PROFILE_READ_WORKFLOW_ID_PREFIX,
        trigger_label="On-Demand",
        target_template="Profile Read · {suffix}",
        max_suffix_length=12,
    ),
)


def default_energy_pipeline_specs() -> tuple[PipelineGraphSpec, ...]:
    """Return the canonical read-only Energy integration pipeline topologies."""
    return (
        PipelineGraphSpec(
            pipeline_id="ami_interval_ingest",
            name="AMI Interval Ingest & Pre-VEE",
            stages=(
                PipelineStageNode(
                    stage_id="bronze",
                    label="Bronze Raw Landing",
                    kind="INGEST",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.RAW_EVENT_AUDIT,
                    ),
                ),
                PipelineStageNode(
                    stage_id="pre_vee",
                    label="Pre-VEE & OBIS Normalize",
                    kind="TRANSFORM",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.STRACE_EVENT,
                        event_types=("PRE_VEE_COMPLETED", "BATCH_PROCESSED", "PROFILE_READ_PARSED"),
                        failed_event_types=("PRE_VEE_FAILED", "BATCH_QUARANTINED"),
                    ),
                ),
                PipelineStageNode(
                    stage_id="silver",
                    label="Silver Iceberg & Parquet",
                    kind="SINK",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.STRACE_EVENT,
                        event_types=("SILVER_WRITTEN", "BATCH_PROCESSED"),
                    ),
                ),
                PipelineStageNode(
                    stage_id="egress",
                    label="MDM / SAP Delivery Ledger",
                    kind="EGRESS",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.DELIVERY_LEDGER,
                    ),
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="bronze", target_stage_id="pre_vee"),
                PipelineEdge(source_stage_id="pre_vee", target_stage_id="silver"),
                PipelineEdge(source_stage_id="silver", target_stage_id="egress"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="mdm_scheduled_extraction",
            name="MDM Scheduled Multi-HES Extraction",
            stages=(
                PipelineStageNode(
                    stage_id="extract_cmd",
                    label="MDM Extract Command",
                    kind="TRIGGER",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.WORKFLOW_ACTIVE,
                        workflow_types=(EnergyWorkflowType.MDM_HES_EXTRACT.value,),
                    ),
                ),
                PipelineStageNode(
                    stage_id="hes_slices",
                    label="HES Extract Responses",
                    kind="WORKFLOW",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.WORKFLOW_ACTIVE,
                        workflow_types=(
                            EnergyWorkflowType.MDM_HES_EXTRACT.value,
                            EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value,
                        ),
                        count_as_lag=True,
                    ),
                ),
                PipelineStageNode(
                    stage_id="mdm_deliver",
                    label="MDM Two-Phase Delivery",
                    kind="EGRESS",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.DELIVERY_LEDGER,
                    ),
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="extract_cmd", target_stage_id="hes_slices"),
                PipelineEdge(source_stage_id="hes_slices", target_stage_id="mdm_deliver"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="outage_feeder_escalation",
            name="Outage Feeder Escalation",
            stages=(
                PipelineStageNode(
                    stage_id="last_gasp",
                    label="HES Last-Gasp Events",
                    kind="INGEST",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.ENTITY_COUNT,
                        entity_key=EnergyEntity.METER_EVENT.explorer_key,
                        filter_column="event_category",
                        filter_values=(MeterEventCategory.OUTAGE.value,),
                        timestamp_column="detected_at_utc",
                    ),
                ),
                PipelineStageNode(
                    stage_id="feeder_group",
                    label="Feeder / Transformer Lease",
                    kind="WORKFLOW",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.ENTITY_COUNT,
                        entity_key=EnergyEntity.METER_EVENT.explorer_key,
                        filter_column="status",
                        filter_values=("OPEN",),
                        count_as_lag=True,
                    ),
                ),
                PipelineStageNode(
                    stage_id="oms_publish",
                    label="OMS Outage Publication",
                    kind="EGRESS",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.DELIVERY_LEDGER,
                        entity_types=(
                            EnergyEntity.METER_EVENT.value,
                            EnergyEntity.METER_EVENT_CLUSTER.value,
                        ),
                    ),
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="last_gasp", target_stage_id="feeder_group"),
                PipelineEdge(source_stage_id="feeder_group", target_stage_id="oms_publish"),
            ),
        ),
    )
