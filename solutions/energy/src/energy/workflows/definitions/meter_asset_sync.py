"""Deterministic Temporal workflow synchronizing an SCD-2 MeterAsset to ERP/CIS master data."""

from __future__ import annotations

from temporalio import workflow

from energy.workflows.contracts import (
    ErpSyncOutcomeDto,
    MeterAssetSyncInput,
    ParentLinkedSignal,
    SyncMeterAssetActivityRequestDto,
)
from energy.workflows.definitions._parent_wait import (
    ACTIVITY_CHECK_PARENT_GEM,
    await_and_sync_parent_gated_entity,
    buffer_parent_linked_signal,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import workflow_tier

_ACTIVITY_SYNC_METER_ASSET = "energy.sync_meter_asset"


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_CHECK_PARENT_GEM, _ACTIVITY_SYNC_METER_ASSET),
)
@workflow.defn(name="energy.MeterAssetSyncWorkflow")
class MeterAssetSyncWorkflow:
    """Durable workflow syncing a canonical MeterAsset with validated Signal parent GEM waiting."""

    def __init__(self) -> None:
        self._parent_signals: list[ParentLinkedSignal] = []

    @workflow.signal(name="parent_entity_linked")
    def parent_entity_linked(self, signal: ParentLinkedSignal) -> None:
        buffer_parent_linked_signal(self._parent_signals, signal)

    @workflow.run
    async def run(self, cmd: MeterAssetSyncInput) -> ErpSyncOutcomeDto:
        return await await_and_sync_parent_gated_entity(
            activity_name=_ACTIVITY_SYNC_METER_ASSET,
            canonical_id=cmd.meter_serial,
            target_system=cmd.target_system,
            required_service_point_id=cmd.required_service_point_id,
            parent_wait_timeout_seconds=cmd.parent_wait_timeout_seconds,
            signal_buffer=self._parent_signals,
            build_request=lambda external_sp_id: SyncMeterAssetActivityRequestDto(
                meter_serial=cmd.meter_serial,
                target_system=cmd.target_system,
                idempotency_key=cmd.idempotency_key,
                correlation_id=cmd.correlation_id,
                external_service_point_id=external_sp_id,
            ),
        )
