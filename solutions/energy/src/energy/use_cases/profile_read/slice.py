"""Self-contained UseCaseSlice declaration for all 8 HES On-Demand Profile Read workflows."""

from __future__ import annotations

from energy.domain.entity_specs_profile import (
    PROFILE_READ_BATCHES_SPEC,
    PROFILE_READ_COMMANDS_SPEC,
    ProfileReadBatchFilterParam,
)
from energy.domain.models import (
    PROFILE_READ_WORKFLOW_ID_PREFIX,
    EnergyEntity,
    ProfileCommandDestination,
    ProfileReadName,
)
from energy.domain.policies.profile_read import build_profile_read_policy_descriptor
from energy.use_cases.profile_read.contracts import (
    WORKFLOW_BILLING_HESDB,
    WORKFLOW_BILLING_METER,
    WORKFLOW_DAILY_LOAD_HESDB,
    WORKFLOW_DAILY_LOAD_METER,
    WORKFLOW_DELTA_LOAD_HESDB,
    WORKFLOW_DELTA_LOAD_METER,
    WORKFLOW_INSTANTANEOUS_HESDB,
    WORKFLOW_INSTANTANEOUS_METER,
)
from runtime import ActivityRegistrationSpec, CallableRef, UseCaseSlice
from runtime.entity_specs import DeliveryWorkflowIdRule, WorkflowPrefixPresentationRule
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowEntityFilterDto,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

_PROFILE_ENTITY_KEYS = (
    EnergyEntity.PROFILE_READ_BATCH.explorer_key,
    EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
)


def _build_profile_workflow_entry(
    *,
    workflow_type: str,
    display_name: str,
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
    description: str,
) -> WorkflowCatalogEntryDto:
    filters = tuple(
        WorkflowEntityFilterDto(entity_key=entity_key, param=param, value=value)
        for entity_key in _PROFILE_ENTITY_KEYS
        for param, value in (
            (ProfileReadBatchFilterParam.PROFILE_NAME.value, profile_name.value),
            (ProfileReadBatchFilterParam.COMMAND_TO.value, destination.value),
        )
    )
    return WorkflowCatalogEntryDto(
        workflow_type=workflow_type,
        display_name=display_name,
        tags=("ami",),
        entity_keys=_PROFILE_ENTITY_KEYS,
        entity_filters=filters,
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=description,
        contains_pii=False,
    )


_PROFILE_READ_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_INSTANTANEOUS_HESDB,
        display_name="Instantaneous Profile Read (HESDB)",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        description=(
            "Reads on-demand Instantaneous Profile snapshots from HESDB with Bronze archiving, "
            "OBIS normalization, and Kafka status publishing."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_INSTANTANEOUS_METER,
        display_name="Instantaneous Profile Read (Meter)",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        destination=ProfileCommandDestination.METER,
        description=(
            "Dispatches live on-demand Instantaneous Profile reads to smart meters with bounded "
            "retry loops, Bronze archiving, OBIS normalization, and Kafka delivery."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_DAILY_LOAD_HESDB,
        display_name="Daily Load Profile Read (HESDB)",
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        description=(
            "Reads windowed Daily Load Profile history from HESDB with Bronze archiving, "
            "OBIS normalization, and Kafka delivery."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_DAILY_LOAD_METER,
        display_name="Daily Load Profile Read (Meter)",
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        destination=ProfileCommandDestination.METER,
        description=(
            "Dispatches live windowed Daily Load Profile reads to smart meters with bounded "
            "retry loops, Bronze archiving, OBIS normalization, and Kafka delivery."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_DELTA_LOAD_HESDB,
        display_name="Delta Load Profile Read (HESDB)",
        profile_name=ProfileReadName.DELTA_LOAD_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        description=(
            "Reads windowed Delta Load Profile intervals from HESDB with Bronze archiving, "
            "OBIS normalization, and Kafka delivery."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_DELTA_LOAD_METER,
        display_name="Delta Load Profile Read (Meter)",
        profile_name=ProfileReadName.DELTA_LOAD_PROFILE,
        destination=ProfileCommandDestination.METER,
        description=(
            "Dispatches live windowed Delta Load Profile reads to smart meters with bounded "
            "retry loops, Bronze archiving, OBIS normalization, and Kafka delivery."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_BILLING_HESDB,
        display_name="Billing Profile Read (HESDB)",
        profile_name=ProfileReadName.BILLING_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        description=(
            "Reads windowed Billing Profile registers from HESDB with Bronze archiving, "
            "OBIS normalization, and Kafka delivery."
        ),
    ),
    _build_profile_workflow_entry(
        workflow_type=WORKFLOW_BILLING_METER,
        display_name="Billing Profile Read (Meter)",
        profile_name=ProfileReadName.BILLING_PROFILE,
        destination=ProfileCommandDestination.METER,
        description=(
            "Dispatches live windowed Billing Profile reads to smart meters with bounded "
            "retry loops, Bronze archiving, OBIS normalization, and Kafka delivery."
        ),
    ),
)

PROFILE_READ_SLICE = UseCaseSlice(
    name="profile_read",
    workflows=_PROFILE_READ_WORKFLOW_CATALOG,
    workflow_classes=(
        CallableRef(
            "energy.use_cases.profile_read.workflow", "InstantaneousHesdbProfileReadWorkflow"
        ),
        CallableRef(
            "energy.use_cases.profile_read.workflow", "InstantaneousMeterProfileReadWorkflow"
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "DailyLoadHesdbProfileReadWorkflow"),
        CallableRef("energy.use_cases.profile_read.workflow", "DailyLoadMeterProfileReadWorkflow"),
        CallableRef("energy.use_cases.profile_read.workflow", "DeltaLoadHesdbProfileReadWorkflow"),
        CallableRef("energy.use_cases.profile_read.workflow", "DeltaLoadMeterProfileReadWorkflow"),
        CallableRef("energy.use_cases.profile_read.workflow", "BillingHesdbProfileReadWorkflow"),
        CallableRef("energy.use_cases.profile_read.workflow", "BillingMeterProfileReadWorkflow"),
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
    passthrough_modules=(
        "energy.domain.models.profile_read_enums",
        "energy.use_cases.profile_read.contracts",
    ),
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
