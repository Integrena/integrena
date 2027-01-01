"""Self-contained UseCaseSlice for GIS GridTopology Entity Sync."""

from __future__ import annotations

from energy.domain.models import EnergyEntity
from entity_sync import ENTITY_SYNC_STREAM_TASK_QUEUE
from runtime import CallableRef, UseCaseSlice
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

WORKFLOW_GRID_TOPOLOGY_SYNC = "energy.GridTopologySyncWorkflow"

_SYNC_TRIGGERS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)

GRID_TOPOLOGY_SYNC_SLICE = UseCaseSlice(
    name="grid_topology_sync",
    workflows=(
        WorkflowCatalogEntryDto(
            workflow_type=WORKFLOW_GRID_TOPOLOGY_SYNC,
            display_name="Grid Topology Sync",
            tags=("master-data",),
            entity_keys=(EnergyEntity.GRID_TOPOLOGY.explorer_key,),
            pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            trigger_kinds=_SYNC_TRIGGERS,
            task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
            description="Syncs GIS electrical network topology (Substation, Feeder, Transformer) across utility apps.",
            contains_pii=False,
            include_entity_sync_runs=True,
        ),
    ),
    syncable_entity_factories=(
        CallableRef(
            "energy.use_cases.grid_topology_sync.adapter",
            "build_grid_topology_sync_adapter",
        ),
    ),
)

__all__ = ["GRID_TOPOLOGY_SYNC_SLICE", "WORKFLOW_GRID_TOPOLOGY_SYNC"]
