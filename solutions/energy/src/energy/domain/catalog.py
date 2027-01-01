"""Declarative Energy workflow catalog and pipeline graph specifications (zero FastAPI/worker deps)."""

from __future__ import annotations

from enum import StrEnum

from connections import (
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from energy.domain.entity_specs_ops import EnergyFilterParam
from energy.domain.models import EnergyEntity, MeterEventCategory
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
ENERGY_CONNECTION_SYNC_WORKFLOW_NAME = "energy.ConnectionEntitySyncWorkflow"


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
    PROFILE_READ_EXPIRY_SWEEP = "energy.ProfileReadExpirySweepWorkflow"
    MDM_HES_EXTRACT = "energy.MdmHesExtractWorkflow"
    HES_VENDOR_EXTRACT_CHILD = "energy.HesVendorExtractChildWorkflow"
    REMOTE_DISCONNECT_BATCH = "energy.RemoteDisconnectBatchWorkflow"
    OUTAGE_ESCALATION_SWEEP = "energy.OutageEscalationSweepWorkflow"
    METER_ASSET_SYNC = "energy.MeterAssetSyncWorkflow"
    SERVICE_ORDER_SYNC = "energy.ServiceOrderSyncWorkflow"
    WORK_ORDER_SYNC = "energy.WorkOrderSyncWorkflow"


ENERGY_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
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
        workflow_type="energy.MdmHesExtractWorkflow",
        display_name="Bulk Historical Interval Export (HES → MDM)",
        tags=("ami",),
        entity_keys=(EnergyEntity.INTERVAL_READINGS.explorer_key,),
        bulk_view=WorkflowBulkViewKind.BULK_EXTRACTIONS,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Orchestrates multi-HES scatter-gather interval extraction jobs and delivers "
            "validated slices to MDM."
        ),
        contains_pii=False,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        display_name="Remote Meter Disconnection (CIS → HES)",
        tags=("credit",),
        entity_keys=(EnergyEntity.DEVICE_COMMAND.explorer_key,),
        trigger_kind=WorkflowTriggerKind.API,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Evaluates regulatory windows, Happy Hours, holidays, moratoriums, life-support safety, "
            "and live CIS billing before dispatching remote disconnects to HES."
        ),
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.MeterAssetSyncWorkflow",
        display_name="Meter Asset Sync",
        tags=("master-data",),
        entity_keys=(EnergyEntity.METER_ASSET.explorer_key,),
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        trigger_kinds=(
            WorkflowTriggerKind.WEBHOOK,
            WorkflowTriggerKind.SCHEDULED,
            WorkflowTriggerKind.MANUAL,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description="Syncs Meter Asset lifecycle records across connected utility applications.",
        contains_pii=True,
        include_entity_sync_runs=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.ServiceOrderSyncWorkflow",
        display_name="Service Order Sync",
        tags=("master-data",),
        entity_keys=(EnergyEntity.SERVICE_ORDER.explorer_key,),
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        trigger_kinds=(
            WorkflowTriggerKind.WEBHOOK,
            WorkflowTriggerKind.SCHEDULED,
            WorkflowTriggerKind.MANUAL,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description="Syncs connect/disconnect Service Orders across connected utility applications.",
        contains_pii=True,
        include_entity_sync_runs=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.WorkOrderSyncWorkflow",
        display_name="Work Order Sync",
        tags=("master-data",),
        entity_keys=(EnergyEntity.WORK_ORDER.explorer_key,),
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        trigger_kinds=(
            WorkflowTriggerKind.WEBHOOK,
            WorkflowTriggerKind.SCHEDULED,
            WorkflowTriggerKind.MANUAL,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description="Syncs field maintenance Work Orders across connected utility applications.",
        contains_pii=True,
        include_entity_sync_runs=True,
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
        "energy.RemoteDisconnectBatchWorkflow",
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
)


def default_energy_pipeline_specs() -> tuple[PipelineGraphSpec, ...]:
    """Return the canonical read-only Energy integration pipeline topologies."""
    return (
        PipelineGraphSpec(
            pipeline_id="ami_interval_ingest",
            name="AMI Interval Ingest & Pre-VEE",
            stages=(
                PipelineStageNode(stage_id="bronze", label="Bronze Raw Landing", kind="INGEST"),
                PipelineStageNode(
                    stage_id="pre_vee", label="Pre-VEE & OBIS Normalize", kind="TRANSFORM"
                ),
                PipelineStageNode(stage_id="silver", label="Silver Iceberg & Parquet", kind="SINK"),
                PipelineStageNode(
                    stage_id="egress", label="MDM / SAP Delivery Ledger", kind="EGRESS"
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
                    stage_id="extract_cmd", label="MDM Extract Command", kind="TRIGGER"
                ),
                PipelineStageNode(
                    stage_id="hes_slices", label="Parallel HES Slices", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="mdm_deliver", label="MDM Two-Phase Delivery", kind="EGRESS"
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
                    stage_id="last_gasp", label="HES Last-Gasp Events", kind="INGEST"
                ),
                PipelineStageNode(
                    stage_id="feeder_group", label="Feeder / Transformer Lease", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="oms_publish", label="OMS Outage Publication", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="last_gasp", target_stage_id="feeder_group"),
                PipelineEdge(source_stage_id="feeder_group", target_stage_id="oms_publish"),
            ),
        ),
    )
