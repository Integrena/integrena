"""Self-contained UseCaseSlice for MeterAsset 2-Way CRUD Entity Sync."""

from __future__ import annotations

from energy.domain.models import EnergyEntity
from entity_sync import ENTITY_SYNC_STREAM_TASK_QUEUE
from runtime import CallableRef, UseCaseSlice
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

WORKFLOW_METER_ASSET_SYNC = "energy.MeterAssetSyncWorkflow"

_SYNC_TRIGGERS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)

METER_ASSET_SYNC_SLICE = UseCaseSlice(
    name="meter_asset_sync",
    workflows=(
        WorkflowCatalogEntryDto(
            workflow_type=WORKFLOW_METER_ASSET_SYNC,
            display_name="Meter Asset Sync",
            tags=("master-data",),
            entity_keys=(EnergyEntity.METER_ASSET.explorer_key,),
            pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            trigger_kinds=_SYNC_TRIGGERS,
            task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
            description="Syncs Meter Asset lifecycle records across connected utility applications.",
            contains_pii=False,
            include_entity_sync_runs=True,
        ),
    ),
    syncable_entity_factories=(
        CallableRef(
            "energy.use_cases.meter_asset_sync.adapter",
            "build_meter_asset_sync_adapter",
        ),
    ),
)

__all__ = ["METER_ASSET_SYNC_SLICE", "WORKFLOW_METER_ASSET_SYNC"]
