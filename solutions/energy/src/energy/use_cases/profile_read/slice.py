"""Self-contained UseCaseSlice declaration for HES On-Demand Profile Reads (all 8 use cases)."""

from __future__ import annotations

from energy.domain.entity_specs_profile import (
    PROFILE_READ_BATCHES_SPEC,
    PROFILE_READ_COMMANDS_SPEC,
)
from energy.domain.models import PROFILE_READ_WORKFLOW_ID_PREFIX, EnergyEntity
from energy.domain.policies.profile_read import build_profile_read_policy_descriptor
from energy.use_cases.profile_read.contracts import PROFILE_READ_WORKFLOW_NAME
from runtime import ActivityRegistrationSpec, CallableRef, UseCaseSlice
from runtime.entity_specs import DeliveryWorkflowIdRule, WorkflowPrefixPresentationRule
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

PROFILE_READ_SLICE = UseCaseSlice(
    name="profile_read",
    workflows=(
        WorkflowCatalogEntryDto(
            workflow_type=PROFILE_READ_WORKFLOW_NAME,
            display_name="HES On-Demand Profile Read",
            category=WorkflowCategory.BUSINESS,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            description=(
                "Executes on-demand Instant, Daily Load, Delta Load, and Billing profile reads "
                "against HESDB or live meters with Bronze archiving, OBIS normalization, and Kafka delivery."
            ),
            contains_pii=False,
        ),
    ),
    workflow_classes=(
        CallableRef("energy.use_cases.profile_read.workflow", "ProfileReadBatchWorkflow"),
    ),
    activity_registrations=(
        ActivityRegistrationSpec(
            CallableRef("energy.use_cases.profile_read.wiring", "build_activities"),
            name="profile_read",
        ),
    ),
    api_routers=(CallableRef("energy.use_cases.profile_read.routes", "router"),),
    entity_table_specs=(PROFILE_READ_BATCHES_SPEC, PROFILE_READ_COMMANDS_SPEC),
    policy_type_descriptors=(build_profile_read_policy_descriptor(),),
    passthrough_modules=("energy.use_cases.profile_read.contracts",),
    delivery_workflow_id_rules=(
        DeliveryWorkflowIdRule(
            entity_types=frozenset({EnergyEntity.PROFILE_READ_COMMAND.value}),
            direct_correlation_prefixes=(PROFILE_READ_WORKFLOW_ID_PREFIX,),
        ),
    ),
    workflow_presentation_rules=(
        WorkflowPrefixPresentationRule(
            prefix=PROFILE_READ_WORKFLOW_ID_PREFIX,
            trigger_label="On-Demand",
            target_template="Profile Read · {suffix}",
            max_suffix_length=12,
        ),
    ),
)

__all__ = ["PROFILE_READ_SLICE"]
