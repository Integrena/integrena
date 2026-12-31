"""Self-contained UseCaseSlice declaration for all 8 async Profile Read connected pairs."""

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
    PROFILE_READ_CALLBACK_CONSUMER_GROUP,
    PROFILE_READ_CALLBACK_DEFAULT_TOPIC,
    PROFILE_READ_CALLBACK_MAX_BATCH_BYTES,
    PROFILE_READ_CALLBACK_MAX_BATCH_SIZE,
    PROFILE_READ_CALLBACK_MAX_BATCH_WAIT_MS,
    PROFILE_READ_CALLBACK_TRIGGER_NAME,
    PROFILE_READ_STREAM_DIRECT_TASK_QUEUE,
    PROFILE_READ_WEBHOOK_RESPONSE_WORKFLOWS,
    WORKFLOW_BILLING_HESDB,
    WORKFLOW_BILLING_HESDB_KAFKA,
    WORKFLOW_BILLING_HESDB_RESPONSE,
    WORKFLOW_BILLING_METER,
    WORKFLOW_BILLING_METER_KAFKA,
    WORKFLOW_BILLING_METER_RESPONSE,
    WORKFLOW_DAILY_LOAD_HESDB,
    WORKFLOW_DAILY_LOAD_HESDB_KAFKA,
    WORKFLOW_DAILY_LOAD_HESDB_RESPONSE,
    WORKFLOW_DAILY_LOAD_METER,
    WORKFLOW_DAILY_LOAD_METER_KAFKA,
    WORKFLOW_DAILY_LOAD_METER_RESPONSE,
    WORKFLOW_DELTA_LOAD_HESDB,
    WORKFLOW_DELTA_LOAD_HESDB_KAFKA,
    WORKFLOW_DELTA_LOAD_HESDB_RESPONSE,
    WORKFLOW_DELTA_LOAD_METER,
    WORKFLOW_DELTA_LOAD_METER_KAFKA,
    WORKFLOW_DELTA_LOAD_METER_RESPONSE,
    WORKFLOW_INSTANTANEOUS_HESDB,
    WORKFLOW_INSTANTANEOUS_HESDB_KAFKA,
    WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE,
    WORKFLOW_INSTANTANEOUS_METER,
    WORKFLOW_INSTANTANEOUS_METER_KAFKA,
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
)
from runtime import ActivityRegistrationSpec, CallableRef, StreamTriggerSpec, UseCaseSlice
from runtime.entity_specs import DeliveryWorkflowIdRule, WorkflowPrefixPresentationRule
from temporal.contracts import (
    StreamDispatchMode,
    WorkflowCatalogEntryDto,
    WorkflowEntityFilterDto,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

_PROFILE_ENTITY_KEYS = (
    EnergyEntity.PROFILE_READ_BATCH.explorer_key,
    EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
)


def _profile_filters(
    profile_name: ProfileReadName, destination: ProfileCommandDestination
) -> tuple[WorkflowEntityFilterDto, ...]:
    return tuple(
        WorkflowEntityFilterDto(entity_key=entity_key, param=param, value=value)
        for entity_key in _PROFILE_ENTITY_KEYS
        for param, value in (
            (ProfileReadBatchFilterParam.PROFILE_NAME.value, profile_name.value),
            (ProfileReadBatchFilterParam.COMMAND_TO.value, destination.value),
        )
    )


def _profile_connected_pair(
    *,
    group_key: str,
    group_label: str,
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
    dispatch_type: str,
    response_type: str,
    kafka_stream_type: str,
) -> tuple[WorkflowCatalogEntryDto, WorkflowCatalogEntryDto, WorkflowCatalogEntryDto]:
    filters = _profile_filters(profile_name, destination)
    return (
        WorkflowCatalogEntryDto(
            workflow_type=dispatch_type,
            display_name=f"{group_label} · Send Command to HES",
            tags=("ami",),
            entity_keys=_PROFILE_ENTITY_KEYS,
            entity_filters=filters,
            trigger_kind=WorkflowTriggerKind.API,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            description=(
                f"Dispatches {group_label} commands to HES, archives Sync ACK to Bronze, "
                "and registers durable async callback links."
            ),
            contains_pii=False,
            flow_group_key=group_key,
            flow_group_label=group_label,
            step_order=1,
        ),
        WorkflowCatalogEntryDto(
            workflow_type=response_type,
            display_name=f"{group_label} · Receive Data from HES (Webhook)",
            tags=("ami",),
            entity_keys=_PROFILE_ENTITY_KEYS,
            entity_filters=filters,
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            description=(
                f"Receives HMAC-signed HTTP webhook callbacks for {group_label}, normalizes "
                "OBIS registers, and publishes to MDM Kafka."
            ),
            contains_pii=False,
            flow_group_key=group_key,
            flow_group_label=group_label,
            parent_workflow_type=dispatch_type,
            step_order=2,
        ),
        WorkflowCatalogEntryDto(
            workflow_type=kafka_stream_type,
            display_name=f"{group_label} · Receive Data from HES (Kafka)",
            tags=("ami", "stream-direct"),
            entity_keys=_PROFILE_ENTITY_KEYS,
            entity_filters=filters,
            trigger_kind=WorkflowTriggerKind.STREAM,
            task_queue=PROFILE_READ_STREAM_DIRECT_TASK_QUEUE,
            description=(
                f"Streams async Kafka callbacks for {group_label} via Stream Direct (HES -> "
                "Integrena -> MDM) with zero hot-path RustFS I/O and tiered audit bundles."
            ),
            contains_pii=False,
            flow_group_key=group_key,
            flow_group_label=group_label,
            parent_workflow_type=dispatch_type,
            step_order=2,
        ),
    )


_PROFILE_READ_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    *_profile_connected_pair(
        group_key="profile-read-instantaneous-hesdb",
        group_label="Instantaneous Profile Read (HESDB)",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        dispatch_type=WORKFLOW_INSTANTANEOUS_HESDB,
        response_type=WORKFLOW_INSTANTANEOUS_HESDB_RESPONSE,
        kafka_stream_type=WORKFLOW_INSTANTANEOUS_HESDB_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-instantaneous-meter",
        group_label="Instantaneous Profile Read (Meter)",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        destination=ProfileCommandDestination.METER,
        dispatch_type=WORKFLOW_INSTANTANEOUS_METER,
        response_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
        kafka_stream_type=WORKFLOW_INSTANTANEOUS_METER_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-daily-load-hesdb",
        group_label="Daily Load Profile Read (HESDB)",
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        dispatch_type=WORKFLOW_DAILY_LOAD_HESDB,
        response_type=WORKFLOW_DAILY_LOAD_HESDB_RESPONSE,
        kafka_stream_type=WORKFLOW_DAILY_LOAD_HESDB_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-daily-load-meter",
        group_label="Daily Load Profile Read (Meter)",
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        destination=ProfileCommandDestination.METER,
        dispatch_type=WORKFLOW_DAILY_LOAD_METER,
        response_type=WORKFLOW_DAILY_LOAD_METER_RESPONSE,
        kafka_stream_type=WORKFLOW_DAILY_LOAD_METER_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-delta-load-hesdb",
        group_label="Delta Load Profile Read (HESDB)",
        profile_name=ProfileReadName.DELTA_LOAD_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        dispatch_type=WORKFLOW_DELTA_LOAD_HESDB,
        response_type=WORKFLOW_DELTA_LOAD_HESDB_RESPONSE,
        kafka_stream_type=WORKFLOW_DELTA_LOAD_HESDB_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-delta-load-meter",
        group_label="Delta Load Profile Read (Meter)",
        profile_name=ProfileReadName.DELTA_LOAD_PROFILE,
        destination=ProfileCommandDestination.METER,
        dispatch_type=WORKFLOW_DELTA_LOAD_METER,
        response_type=WORKFLOW_DELTA_LOAD_METER_RESPONSE,
        kafka_stream_type=WORKFLOW_DELTA_LOAD_METER_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-billing-hesdb",
        group_label="Billing Profile Read (HESDB)",
        profile_name=ProfileReadName.BILLING_PROFILE,
        destination=ProfileCommandDestination.HESDB,
        dispatch_type=WORKFLOW_BILLING_HESDB,
        response_type=WORKFLOW_BILLING_HESDB_RESPONSE,
        kafka_stream_type=WORKFLOW_BILLING_HESDB_KAFKA,
    ),
    *_profile_connected_pair(
        group_key="profile-read-billing-meter",
        group_label="Billing Profile Read (Meter)",
        profile_name=ProfileReadName.BILLING_PROFILE,
        destination=ProfileCommandDestination.METER,
        dispatch_type=WORKFLOW_BILLING_METER,
        response_type=WORKFLOW_BILLING_METER_RESPONSE,
        kafka_stream_type=WORKFLOW_BILLING_METER_KAFKA,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
        display_name="Profile Read Async Expiry Sweep",
        tags=("ami",),
        entity_keys=_PROFILE_ENTITY_KEYS,
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Periodically claims overdue WAITING async profile links and publishes EXPIRED "
            "outcomes to MDM Kafka."
        ),
        is_system=True,
        contains_pii=False,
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
            "energy.use_cases.profile_read.response_workflow",
            "InstantaneousHesdbProfileResponseWorkflow",
        ),
        CallableRef(
            "energy.use_cases.profile_read.workflow", "InstantaneousMeterProfileReadWorkflow"
        ),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "InstantaneousMeterProfileResponseWorkflow",
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "DailyLoadHesdbProfileReadWorkflow"),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "DailyLoadHesdbProfileResponseWorkflow",
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "DailyLoadMeterProfileReadWorkflow"),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "DailyLoadMeterProfileResponseWorkflow",
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "DeltaLoadHesdbProfileReadWorkflow"),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "DeltaLoadHesdbProfileResponseWorkflow",
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "DeltaLoadMeterProfileReadWorkflow"),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "DeltaLoadMeterProfileResponseWorkflow",
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "BillingHesdbProfileReadWorkflow"),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "BillingHesdbProfileResponseWorkflow",
        ),
        CallableRef("energy.use_cases.profile_read.workflow", "BillingMeterProfileReadWorkflow"),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "BillingMeterProfileResponseWorkflow",
        ),
        CallableRef(
            "energy.use_cases.profile_read.response_workflow",
            "ProfileReadExpirySweepWorkflow",
        ),
    ),
    webhook_command_workflows=PROFILE_READ_WEBHOOK_RESPONSE_WORKFLOWS,
    stream_triggers=(
        StreamTriggerSpec(
            trigger_name=PROFILE_READ_CALLBACK_TRIGGER_NAME,
            topic=PROFILE_READ_CALLBACK_DEFAULT_TOPIC,
            consumer_group=PROFILE_READ_CALLBACK_CONSUMER_GROUP,
            dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
            direct_handler_factory=CallableRef(
                "energy.use_cases.profile_read.stream_handler",
                "build_profile_read_kafka_callback_handler",
            ),
            max_batch_size=PROFILE_READ_CALLBACK_MAX_BATCH_SIZE,
            max_batch_wait_ms=PROFILE_READ_CALLBACK_MAX_BATCH_WAIT_MS,
            max_batch_bytes=PROFILE_READ_CALLBACK_MAX_BATCH_BYTES,
        ),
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
            direct_correlation_prefixes=(PROFILE_READ_WORKFLOW_ID_PREFIX, "cmd:"),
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
