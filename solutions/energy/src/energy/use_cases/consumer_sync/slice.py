"""Self-contained UseCaseSlice for Consumer 2-Way CRUD Entity Sync."""

from __future__ import annotations

from energy.domain.models import EnergyEntity
from entity_sync import (
    ENTITY_SYNC_STREAM_TASK_QUEUE,
    ENTITY_SYNC_WORKFLOW_ID_PREFIX,
)
from runtime import CallableRef, UseCaseSlice
from runtime.entity_specs import WorkflowPrefixPresentationRule
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

WORKFLOW_CONSUMER_SYNC = "energy.ConsumerSyncWorkflow"

_SYNC_TRIGGERS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)

CONSUMER_SYNC_SLICE = UseCaseSlice(
    name="consumer_sync",
    workflows=(
        WorkflowCatalogEntryDto(
            workflow_type=WORKFLOW_CONSUMER_SYNC,
            display_name="Consumer Sync",
            tags=("master-data",),
            entity_keys=(EnergyEntity.CONSUMER.explorer_key,),
            pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            trigger_kinds=_SYNC_TRIGGERS,
            task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
            description="Syncs Consumer records across connected utility applications.",
            contains_pii=True,
            include_entity_sync_runs=True,
        ),
    ),
    syncable_entity_factories=(
        CallableRef("energy.use_cases.consumer_sync.adapter", "build_consumer_sync_adapter"),
    ),
    workflow_presentation_rules=(
        WorkflowPrefixPresentationRule(
            prefix=ENTITY_SYNC_WORKFLOW_ID_PREFIX,
            trigger_label="Entity Sync",
            target_template="Entity Sync · {suffix}",
            max_suffix_length=16,
        ),
    ),
)

__all__ = ["CONSUMER_SYNC_SLICE", "WORKFLOW_CONSUMER_SYNC"]
