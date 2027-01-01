"""Self-contained UseCaseSlice for unified GOLD Hub-and-Spoke Consumer 2-Way CRUD Sync."""

from __future__ import annotations

from energy.domain.models import EnergyEntity
from energy.use_cases.entity_sync.contracts import (
    ENTITY_SYNC_INBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_INBOUND_TOPIC,
    ENTITY_SYNC_INBOUND_TRIGGER_NAME,
    ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_OUTBOUND_TOPIC,
    ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
    ENTITY_SYNC_STREAM_TASK_QUEUE,
    ENTITY_SYNC_WORKFLOW_ID_PREFIX,
    WORKFLOW_CONSUMER_INITIAL_PUSH,
    WORKFLOW_CONSUMER_SYNC,
)
from runtime import ActivityRegistrationSpec, CallableRef, StreamTriggerSpec, UseCaseSlice
from runtime.entity_specs import WorkflowPrefixPresentationRule
from temporal.contracts import (
    StreamDispatchMode,
    WorkflowCatalogEntryDto,
    WorkflowPipelineStages,
    WorkflowTriggerKind,
)

_CONSUMER_ENTITY_KEYS = (EnergyEntity.CONSUMER.explorer_key,)

_ENTITY_SYNC_TRIGGERS = (
    WorkflowTriggerKind.WEBHOOK,
    WorkflowTriggerKind.SCHEDULED,
    WorkflowTriggerKind.MANUAL,
)

_ENTITY_SYNC_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    WorkflowCatalogEntryDto(
        workflow_type=WORKFLOW_CONSUMER_SYNC,
        display_name="Consumer Sync",
        tags=("master-data",),
        entity_keys=_CONSUMER_ENTITY_KEYS,
        pipeline_stages=WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        trigger_kinds=_ENTITY_SYNC_TRIGGERS,
        task_queue=ENTITY_SYNC_STREAM_TASK_QUEUE,
        description="Syncs Consumer records across connected utility applications.",
        contains_pii=True,
        run_workflow_types=(WORKFLOW_CONSUMER_INITIAL_PUSH,),
        include_entity_sync_runs=True,
    ),
)

ENTITY_SYNC_SLICE = UseCaseSlice(
    name="entity_sync",
    workflows=_ENTITY_SYNC_WORKFLOW_CATALOG,
    workflow_classes=(
        CallableRef(
            "energy.use_cases.entity_sync.initial_push_workflow",
            "ConsumerInitialPushWorkflow",
        ),
    ),
    stream_triggers=(
        StreamTriggerSpec(
            trigger_name=ENTITY_SYNC_INBOUND_TRIGGER_NAME,
            topic=ENTITY_SYNC_INBOUND_TOPIC,
            consumer_group=ENTITY_SYNC_INBOUND_CONSUMER_GROUP,
            dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
            direct_handler_factory=CallableRef(
                "energy.use_cases.entity_sync.wiring",
                "build_entity_sync_inbound_handler",
            ),
            max_batch_size=250,
            max_batch_wait_ms=250,
        ),
        StreamTriggerSpec(
            trigger_name=ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
            topic=ENTITY_SYNC_OUTBOUND_TOPIC,
            consumer_group=ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP,
            dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
            direct_handler_factory=CallableRef(
                "energy.use_cases.entity_sync.wiring",
                "build_entity_sync_outbound_handler",
            ),
            max_batch_size=250,
            max_batch_wait_ms=250,
        ),
    ),
    activity_registrations=(
        ActivityRegistrationSpec(
            CallableRef("energy.use_cases.entity_sync.wiring", "build_activities"),
            name="entity_sync",
        ),
    ),
    api_routers=(
        CallableRef("energy.use_cases.entity_sync.routes", "router"),
        CallableRef("energy.use_cases.entity_sync.sync_route_routes", "router"),
    ),
    passthrough_modules=("energy.use_cases.entity_sync.contracts",),
    workflow_presentation_rules=(
        WorkflowPrefixPresentationRule(
            prefix=ENTITY_SYNC_WORKFLOW_ID_PREFIX,
            trigger_label="Entity Sync",
            target_template="Consumer Sync · {suffix}",
            max_suffix_length=16,
        ),
    ),
)

__all__ = ["ENTITY_SYNC_SLICE"]
