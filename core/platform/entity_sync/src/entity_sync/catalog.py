"""Industry-agnostic catalog entry builder for 2-way CRUD entity sync workflows."""

from __future__ import annotations

from entity_sync._enums import ENTITY_SYNC_STREAM_TASK_QUEUE
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

ENTITY_SYNC_TRIGGER_KINDS: tuple[WorkflowTriggerKind, ...] = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)


def build_entity_sync_workflow_entry(
    *,
    workflow_type: str,
    display_name: str,
    entity_key: str,
    description: str,
    contains_pii: bool = False,
    tags: tuple[str, ...] = ("master-data",),
) -> WorkflowCatalogEntryDto:
    """Build a standard Workflows UI catalog entry for a platform-driven 2-way CRUD entity sync."""
    return WorkflowCatalogEntryDto(
        workflow_type=workflow_type,
        display_name=display_name,
        tags=tags,
        entity_keys=(entity_key,),
        pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        trigger_kinds=ENTITY_SYNC_TRIGGER_KINDS,
        task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
        description=description,
        contains_pii=contains_pii,
        include_entity_sync_runs=True,
    )


__all__ = [
    "ENTITY_SYNC_TRIGGER_KINDS",
    "build_entity_sync_workflow_entry",
]
