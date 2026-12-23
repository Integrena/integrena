"""Deterministic Temporal workflow synchronizing a canonical CIS ServiceOrder to ERP/SAP IS-U."""

from __future__ import annotations

from temporalio import workflow

from energy.domain.models import GemEntityType
from energy.use_cases.master_data_sync.contracts.service_order_sync import (
    ServiceOrderSyncInput,
    SyncServiceOrderActivityRequestDto,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.parent_wait import (
    ErpSyncOutcomeDto,
    ParentLinkedSignal,
    await_and_sync_parent_gated_entity,
    buffer_parent_linked_signal,
)
from temporal.registry import workflow_tier

_ACTIVITY_CHECK_PARENT_GEM = "energy.check_parent_gem_link"
_ACTIVITY_SYNC_SERVICE_ORDER = "energy.sync_service_order"


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(_ACTIVITY_CHECK_PARENT_GEM, _ACTIVITY_SYNC_SERVICE_ORDER),
)
@workflow.defn(name="energy.ServiceOrderSyncWorkflow")
class ServiceOrderSyncWorkflow:
    """Durable workflow syncing a canonical ServiceOrder with validated Signal parent GEM waiting."""

    def __init__(self) -> None:
        self._parent_signals: list[ParentLinkedSignal] = []

    @workflow.signal(name="parent_entity_linked")
    def parent_entity_linked(self, signal: ParentLinkedSignal) -> None:
        buffer_parent_linked_signal(self._parent_signals, signal)

    @workflow.run
    async def run(self, cmd: ServiceOrderSyncInput) -> ErpSyncOutcomeDto:
        return await await_and_sync_parent_gated_entity(
            check_activity_name=_ACTIVITY_CHECK_PARENT_GEM,
            sync_activity_name=_ACTIVITY_SYNC_SERVICE_ORDER,
            parent_entity_type=GemEntityType.SERVICE_POINT.value,
            canonical_id=cmd.service_order_id,
            target_system=cmd.target_system,
            required_parent_id=cmd.required_service_point_id,
            parent_wait_timeout_seconds=cmd.parent_wait_timeout_seconds,
            signal_buffer=self._parent_signals,
            build_request=lambda external_sp_id: SyncServiceOrderActivityRequestDto(
                service_order_id=cmd.service_order_id,
                target_system=cmd.target_system,
                idempotency_key=cmd.idempotency_key,
                correlation_id=cmd.correlation_id,
                external_service_point_id=external_sp_id,
            ),
        )
