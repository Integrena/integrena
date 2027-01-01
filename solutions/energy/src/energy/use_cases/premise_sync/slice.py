"""Self-contained UseCaseSlice for Premise 2-Way CRUD Entity Sync."""

from __future__ import annotations

from energy.domain.models import EnergyEntity
from entity_sync import ENTITY_SYNC_STREAM_TASK_QUEUE
from runtime import CallableRef, UseCaseSlice
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

WORKFLOW_PREMISE_SYNC = "energy.PremiseSyncWorkflow"

_SYNC_TRIGGERS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)

PREMISE_SYNC_SLICE = UseCaseSlice(
    name="premise_sync",
    workflows=(
        WorkflowCatalogEntryDto(
            workflow_type=WORKFLOW_PREMISE_SYNC,
            display_name="Premise Sync",
            tags=("master-data",),
            entity_keys=(EnergyEntity.PREMISE.explorer_key,),
            pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            trigger_kinds=_SYNC_TRIGGERS,
            task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
            description="Syncs physical Premise location records across connected utility applications.",
            contains_pii=True,
            include_entity_sync_runs=True,
        ),
    ),
    syncable_entity_factories=(
        CallableRef(
            "energy.use_cases.premise_sync.adapter",
            "build_premise_sync_adapter",
        ),
    ),
)

__all__ = ["PREMISE_SYNC_SLICE", "WORKFLOW_PREMISE_SYNC"]
