"""Thin Temporal @activity.defn facade wiring DI & tiers to Remote Disconnection dispatch/response."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

from temporalio import activity

from audit import RawEventAuditRepositoryPort
from calendars import CalendarRepositoryPort
from connectors.runtime.command_contracts import CommandRouterPort
from connectors.runtime.rest_query import BatchKeyLookupClientPort
from connectors.runtime.result_delivery import ResultDeliveryTransportPort
from correlation import CorrelationRepositoryPort, WorkflowLink, WorkflowLinkRepositoryPort
from energy.domain.models import (
    ConsumerRepositoryPort,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    MeterAssetRepositoryPort,
    MeterEventRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServicePointRepositoryPort,
)
from energy.use_cases.remote_disconnection.dispatch import (
    DisconnectActivityDeps,
    dispatch_hes_command_chunk,
    evaluate_and_plan_disconnect_dispatch,
    evaluate_disconnect_window,
    initialize_disconnect_batch,
)
from energy.use_cases.remote_disconnection.response import (
    build_disconnect_inbound_binding,
    deliver_streaming_result,
    expire_overdue_disconnect_links,
    finalize_disconnect_batch,
    process_inbound_disconnect_batch,
    process_payment_signals,
    process_single_disconnect_inbound_response,
)
from energy.use_cases.remote_disconnection.workflow import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_INIT_DISCONNECT_BATCH,
    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
    ACTIVITY_PROCESS_DISCONNECT_RESPONSE,
    ACTIVITY_PROCESS_PAYMENT_SIGNALS,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
    ProcessDisconnectResponseInput,
    ProcessDisconnectResponseOutcomeDto,
    ProcessPaymentSignalsRequestDto,
    ProcessPaymentSignalsResultDto,
)
from ingress import InboundBindingConfig, InboundMessage, InboundOutcome
from runtime.worker import RuntimeContext
from seedwork import utc_now
from storage.ports import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort
from temporal import ActivityQueueTarget, WorkflowTaskQueue, activity_tier


class RemoteDisconnectActivities:
    """Thin Temporal @activity.defn adapter delegating Step 1 to dispatch.py & Step 2 to response.py."""

    def __init__(
        self,
        *,
        ctx: RuntimeContext | None = None,
        policy_repo: DisconnectPolicyRepositoryPort,
        calendar_repo: CalendarRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort,
        object_storage: ObjectStoragePort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        service_point_repo: ServicePointRepositoryPort,
        consumer_repo: ConsumerRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        hes_command_transport: CommandRouterPort,
        cis_billing_client: BatchKeyLookupClientPort,
        mdm_result_transport: ResultDeliveryTransportPort,
        correlation_repo: CorrelationRepositoryPort | None = None,
        workflow_link_repo: WorkflowLinkRepositoryPort | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._deps = DisconnectActivityDeps(
            ctx=ctx,
            policy_repo=policy_repo,
            calendar_repo=calendar_repo,
            command_repo=command_repo,
            raw_event_repo=raw_event_repo,
            object_storage=object_storage,
            meter_asset_repo=meter_asset_repo,
            meter_hes_binding_repo=meter_hes_binding_repo,
            service_point_repo=service_point_repo,
            consumer_repo=consumer_repo,
            meter_event_repo=meter_event_repo,
            hes_command_transport=hes_command_transport,
            cis_billing_client=cis_billing_client,
            mdm_result_transport=mdm_result_transport,
            correlation_repo=(
                correlation_repo
                if correlation_repo is not None
                else (ctx.correlation_repo if ctx is not None else None)
            ),
            workflow_link_repo=(
                workflow_link_repo
                if workflow_link_repo is not None
                else (ctx.workflow_link_repo if ctx is not None else None)
            ),
            trace_record_link_repo=(
                trace_record_link_repo
                if trace_record_link_repo is not None
                else (ctx.trace_record_link_repo if ctx is not None else None)
            ),
            clock=clock if clock is not None else (ctx.clock if ctx is not None else utc_now),
        )

    async def _deliver_streaming(
        self, *, batch: DeviceCommandBatch, cmd: DeviceCommand, correlation_id: str
    ) -> DeviceCommand:
        return await deliver_streaming_result(
            self._deps, batch=batch, cmd=cmd, correlation_id=correlation_id
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_INIT_DISCONNECT_BATCH)
    async def initialize_disconnect_batch(
        self, req: InitializeBatchRequestDto
    ) -> InitializeBatchResultDto:
        return await initialize_disconnect_batch(self._deps, req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_EVALUATE_DISCONNECT_WINDOW)
    async def evaluate_disconnect_window(
        self, req: EvaluateBatchWindowRequestDto
    ) -> EvaluateBatchWindowResultDto:
        return await evaluate_disconnect_window(self._deps, req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PLAN_DISCONNECT_DISPATCH)
    async def evaluate_and_plan_disconnect_dispatch(
        self, req: PlanDispatchRequestDto
    ) -> PlanDispatchResultDto:
        return await evaluate_and_plan_disconnect_dispatch(
            self._deps, req, deliver_streaming=self._deliver_streaming
        )

    @activity_tier((WorkflowTaskQueue.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name=ACTIVITY_DISPATCH_HES_CHUNK)
    async def dispatch_hes_command_chunk(
        self, req: DispatchHesChunkRequestDto
    ) -> DispatchHesChunkResultDto:
        return await dispatch_hes_command_chunk(
            self._deps, req, deliver_streaming=self._deliver_streaming
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_PAYMENT_SIGNALS)
    async def process_payment_signals(
        self, req: ProcessPaymentSignalsRequestDto
    ) -> ProcessPaymentSignalsResultDto:
        return await process_payment_signals(self._deps, req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_DISCONNECT_BATCH)
    async def finalize_disconnect_batch(
        self, req: FinalizeDisconnectBatchRequestDto
    ) -> FinalizeDisconnectBatchResultDto:
        return await finalize_disconnect_batch(self._deps, req)

    def build_inbound_binding(self) -> InboundBindingConfig:
        """Build the single Root-1 InboundBindingConfig reused across Webhook, Kafka, and API."""
        return build_disconnect_inbound_binding(self._deps)

    async def process_inbound_batch(
        self, messages: Sequence[InboundMessage]
    ) -> tuple[InboundOutcome, ...]:
        """Process inbound HES disconnect responses in bulk and finalize completed batches."""
        return await process_inbound_disconnect_batch(self._deps, messages)

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_DISCONNECT_RESPONSE)
    async def process_inbound_response(
        self, payload: ProcessDisconnectResponseInput
    ) -> ProcessDisconnectResponseOutcomeDto:
        return await process_single_disconnect_inbound_response(
            self._deps, payload, binding=self.build_inbound_binding()
        )

    async def expire_overdue_links(
        self,
        *,
        expired_links: Sequence[WorkflowLink],
        now_utc: datetime,
    ) -> int:
        return await expire_overdue_disconnect_links(
            self._deps, expired_links=expired_links, now_utc=now_utc
        )


__all__ = ["RemoteDisconnectActivities"]
