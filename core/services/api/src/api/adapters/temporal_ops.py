"""Production Layer-1 Temporal Client adapter implementing generic query, replay, sync, and ops ports."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from temporalio.client import Client
from temporalio.client import Interceptor as ClientInterceptor

from api.adapters._temporal_ops_commands import (
    delete_entity_sync_schedule,
    dispatch_entity_sync_workflow,
    dispatch_replay_workflow,
    signal_command_execution,
    start_command_execution,
    upsert_entity_sync_schedule,
)
from api.adapters._temporal_ops_queries import (
    cancel_workflow_scoped,
    control_schedule_scoped,
    get_workflow_detail_scoped,
    list_schedules_page,
    list_workflows_page,
    query_workflow_state,
    terminate_workflow_scoped,
)
from api.adapters._temporal_ops_support import (
    DEFAULT_WORKFLOW_TASK_QUEUE,
    TemporalClientConnector,
    TemporalOpsRuntime,
)
from api.adapters._temporal_ops_write_through import TemporalIndexWriteThrough
from http_api import (
    ConnectionSyncOrchestratorPort,
    IngressTemporalDispatcherPort,
    ReplayWorkflowDispatcherPort,
    TemporalWorkflowQueryPort,
    WorkflowOperationsPort,
)
from seedwork import DomainError, JsonDict, JsonValue, Result
from temporal import (
    TemporalConnectionConfig,
    TemporalScheduleManager,
    TemporalWorkflowInspector,
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
    WorkflowTenantScopePort,
)
from temporal.index import WorkflowIndexWritePort

__all__ = [
    "DEFAULT_WORKFLOW_TASK_QUEUE",
    "TemporalClientConnector",
    "TemporalOpsAdapter",
]


def _utc_now() -> datetime:
    return datetime.now(UTC)


class TemporalOpsAdapter(
    TemporalWorkflowQueryPort,
    ReplayWorkflowDispatcherPort,
    ConnectionSyncOrchestratorPort,
    WorkflowOperationsPort,
    IngressTemporalDispatcherPort,
):
    """Lazy-connecting, fail-closed Layer-1 Temporal client adapter for queries, replays, syncs, and ops."""

    def __init__(
        self,
        *,
        connection_config: TemporalConnectionConfig,
        task_queue: str = DEFAULT_WORKFLOW_TASK_QUEUE,
        replay_workflow_name: str | None = None,
        connection_entity_sync_workflow_name: str | None = None,
        client_connector: TemporalClientConnector | None = None,
        schedule_manager: TemporalScheduleManager | None = None,
        workflow_inspector: TemporalWorkflowInspector | None = None,
        workflow_scope: WorkflowTenantScopePort | None = None,
        client_interceptors: Sequence[ClientInterceptor] = (),
        workflow_index: WorkflowIndexWritePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._task_queue = task_queue
        self._replay_workflow_name = (
            replay_workflow_name.strip() or None if replay_workflow_name is not None else None
        )
        self._connection_entity_sync_workflow_name = (
            connection_entity_sync_workflow_name.strip() or None
            if connection_entity_sync_workflow_name is not None
            else None
        )
        self._schedules = schedule_manager or TemporalScheduleManager()
        self._inspector = workflow_inspector or TemporalWorkflowInspector()
        self._write_through = TemporalIndexWriteThrough(
            writer=workflow_index, default_task_queue=task_queue, clock=clock
        )
        self._runtime = TemporalOpsRuntime(
            connection_config=connection_config,
            client_connector=client_connector,
            workflow_scope=workflow_scope,
            client_interceptors=client_interceptors,
        )

    async def resolve_client(self) -> Result[Client, DomainError]:
        """Expose lazy, fail-closed Temporal Client resolution for platform triggers."""
        return await self._runtime.ensure_client()

    async def aclose(self) -> None:
        """Reset cached Temporal client reference during API shutdown."""
        await self._runtime.reset_client()

    async def query_workflow(
        self, *, workflow_id: str, query_name: str
    ) -> Result[JsonValue | None, DomainError]:
        """Execute a generic Temporal @workflow.query returning a JSON-serializable value."""
        return await query_workflow_state(
            self._runtime, workflow_id=workflow_id, query_name=query_name
        )

    async def trigger_stage_replay(
        self,
        *,
        replay_kind: str,
        target_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        artifact_uri: str | None = None,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        res = await dispatch_replay_workflow(
            self._runtime,
            workflow_name=self._replay_workflow_name,
            task_queue=self._task_queue,
            replay_kind=replay_kind,
            target_id=target_id,
            correlation_id=correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=artifact_uri,
            trace_id=trace_id,
            payload_override=payload_override,
        )
        if res.is_ok:
            await self._write_through.note_started(res.unwrap(), self._replay_workflow_name)
        return res

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        res = await upsert_entity_sync_schedule(
            self._runtime,
            self._schedules,
            workflow_name=self._connection_entity_sync_workflow_name,
            task_queue=self._task_queue,
            schedule_id=schedule_id,
            connection_id=connection_id,
            connection_entity_id=connection_entity_id,
            schedule_interval=schedule_interval,
        )
        if res.is_ok:
            await self._write_through.note_schedule_upserted(
                res.unwrap(), self._connection_entity_sync_workflow_name, schedule_interval
            )
        return res

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        res = await delete_entity_sync_schedule(
            self._runtime, self._schedules, schedule_id=schedule_id
        )
        if res.is_ok:
            await self._write_through.note_schedule_deleted(schedule_id)
        return res

    async def trigger_connection_entity_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        raw_event_audit_id: str | None = None,
        sync_strategy: str | None = None,
        trace_id: str | None = None,
    ) -> Result[str, DomainError]:
        res = await dispatch_entity_sync_workflow(
            self._runtime,
            workflow_name=self._connection_entity_sync_workflow_name,
            task_queue=self._task_queue,
            connection_id=connection_id,
            connection_entity_id=connection_entity_id,
            trigger_type=trigger_type,
            correlation_id=correlation_id,
            sync_run_id=sync_run_id,
            raw_event_audit_id=raw_event_audit_id,
            sync_strategy=sync_strategy,
            trace_id=trace_id,
        )
        if res.is_ok:
            await self._write_through.note_started(
                res.unwrap(), self._connection_entity_sync_workflow_name
            )
        return res

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]:
        res = await cancel_workflow_scoped(
            self._runtime, self._inspector, workflow_id=workflow_id, reason="Stopped by operator"
        )
        if res.is_ok:
            await self._write_through.note_terminal(workflow_id, WorkflowExecutionStatus.CANCELED)
        return res

    async def list_workflows(
        self,
        *,
        status: WorkflowExecutionStatus | None = None,
        workflow_type: str | None = None,
        workflow_types: Sequence[str] | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await list_workflows_page(
            self._runtime,
            self._inspector,
            status=status,
            workflow_type=workflow_type,
            workflow_types=workflow_types,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            page_size=page_size,
            next_page_token=next_page_token,
        )

    async def get_workflow_detail(
        self, *, workflow_id: str, run_id: str | None = None
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        return await get_workflow_detail_scoped(
            self._runtime, self._inspector, workflow_id=workflow_id, run_id=run_id
        )

    async def cancel_workflow(
        self, *, workflow_id: str, reason: str = "", run_id: str | None = None
    ) -> Result[None, DomainError]:
        res = await cancel_workflow_scoped(
            self._runtime, self._inspector, workflow_id=workflow_id, reason=reason, run_id=run_id
        )
        if res.is_ok:
            await self._write_through.note_terminal(workflow_id, WorkflowExecutionStatus.CANCELED)
        return res

    async def terminate_workflow(
        self, *, workflow_id: str, reason: str, run_id: str | None = None
    ) -> Result[None, DomainError]:
        res = await terminate_workflow_scoped(
            self._runtime, self._inspector, workflow_id=workflow_id, reason=reason, run_id=run_id
        )
        if res.is_ok:
            await self._write_through.note_terminal(workflow_id, WorkflowExecutionStatus.TERMINATED)
        return res

    async def list_schedules(
        self, *, page_size: int = 25, next_page_token: str | None = None
    ) -> Result[WorkflowSchedulePage, DomainError]:
        return await list_schedules_page(
            self._runtime, self._inspector, page_size=page_size, next_page_token=next_page_token
        )

    async def pause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]:
        res = await control_schedule_scoped(
            self._runtime, self._inspector, schedule_id=schedule_id, action="pause", note=note
        )
        if res.is_ok:
            await self._write_through.note_schedule_paused(schedule_id, paused=True, note=note)
        return res

    async def unpause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]:
        res = await control_schedule_scoped(
            self._runtime, self._inspector, schedule_id=schedule_id, action="unpause", note=note
        )
        if res.is_ok:
            await self._write_through.note_schedule_paused(schedule_id, paused=False, note=note)
        return res

    async def trigger_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        return await control_schedule_scoped(
            self._runtime, self._inspector, schedule_id=schedule_id, action="trigger"
        )

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        """Start a domain-agnostic Temporal COMMAND workflow idempotently by workflow_type."""
        res = await start_command_execution(
            self._runtime,
            default_task_queue=self._task_queue,
            workflow_type=workflow_type,
            workflow_id=workflow_id,
            payload=payload,
            task_queue=task_queue,
        )
        if res.is_ok:
            await self._write_through.note_started(res.unwrap(), workflow_type, task_queue)
        return res

    async def signal_command_workflow(
        self, *, workflow_id: str, signal_name: str, payload: JsonDict
    ) -> Result[bool, DomainError]:
        """Send a Temporal signal; returns ok(False) cleanly when the target workflow is already closed."""
        return await signal_command_execution(
            self._runtime, workflow_id=workflow_id, signal_name=signal_name, payload=payload
        )
