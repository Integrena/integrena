"""Self-contained UseCaseSlice for WorkOrder 2-Way CRUD Entity Sync."""

from __future__ import annotations

from energy.domain.models import EnergyEntity
from entity_sync import ENTITY_SYNC_STREAM_TASK_QUEUE
from runtime import CallableRef, UseCaseSlice
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

WORKFLOW_WORK_ORDER_SYNC = "energy.WorkOrderSyncWorkflow"

_SYNC_TRIGGERS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)

WORK_ORDER_SYNC_SLICE = UseCaseSlice(
    name="work_order_sync",
    workflows=(
        WorkflowCatalogEntryDto(
            workflow_type=WORKFLOW_WORK_ORDER_SYNC,
            display_name="Work Order Sync",
            tags=("master-data",),
            entity_keys=(EnergyEntity.WORK_ORDER.explorer_key,),
            pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            trigger_kinds=_SYNC_TRIGGERS,
            task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
            description="Syncs field maintenance Work Orders across connected utility applications.",
            contains_pii=False,
            include_entity_sync_runs=True,
        ),
    ),
    syncable_entity_factories=(
        CallableRef(
            "energy.use_cases.work_order_sync.adapter",
            "build_work_order_sync_adapter",
        ),
    ),
)

__all__ = ["WORKFLOW_WORK_ORDER_SYNC", "WORK_ORDER_SYNC_SLICE"]
