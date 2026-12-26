"""Zero-mock unit tests for the business-only notify() facade and leakage barriers."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass

import pytest
from temporalio.common import WorkflowIDReusePolicy

from notification import (
    AlertCategory,
    NotificationSeverity,
    capture_notifications,
    notify,
)
from notification.facade import NotificationExecutionContext, bind_platform_notifier
from notification.temporal.trigger import (
    TemporalNotificationDispatchTrigger,
    TemporalWorkflowStarterPort,
)
from seedwork import (
    AuthorizationError,
    DomainError,
    JsonDict,
    Result,
    TransientError,
    ValidationError,
)
from temporal import WorkflowTaskQueue, WorkflowTenantScopePort


@dataclass(frozen=True)
class _DispatchedCall:
    event_type: str
    category: AlertCategory
    severity: NotificationSeverity
    title: str
    summary: str
    dedup_key: str
    idempotency_key: str
    source_service: str
    correlation_id: str | None
    deep_link_path: str | None
    payload: JsonDict | None


class _RecordingDispatcher:
    def __init__(self, error: DomainError | None = None) -> None:
        self._error = error
        self.calls: list[_DispatchedCall] = []

    async def dispatch(
        self,
        *,
        event_type: str,
        category: AlertCategory,
        severity: NotificationSeverity,
        title: str,
        summary: str,
        dedup_key: str,
        idempotency_key: str,
        source_service: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        deep_link_path: str | None = None,
        payload: JsonDict | None = None,
        recipient_subject: str | None = None,
    ) -> Result[str, DomainError]:
        _ = (recipient_subject, trace_id)
        self.calls.append(
            _DispatchedCall(
                event_type,
                category,
                severity,
                title,
                summary,
                dedup_key,
                idempotency_key,
                source_service,
                correlation_id,
                deep_link_path,
                payload,
            )
        )
        if self._error is not None:
            return Result.fail(self._error)
        return Result.ok(f"ten_secret:ntf-{idempotency_key[:16]}")

    async def dispatch_delivery_retry(
        self, *, delivery_id: str, severity: NotificationSeverity
    ) -> Result[str, DomainError]:
        _ = (delivery_id, severity)
        return Result.ok("retry-wf")


class _RecordingWorkflowStarter:
    def __init__(self) -> None:
        self.started: list[tuple[str, str, str]] = []

    async def start_workflow(
        self,
        workflow: str,
        arg: object,
        *,
        id: str,
        task_queue: str,
        id_reuse_policy: WorkflowIDReusePolicy,
        rpc_timeout: object = None,
    ) -> object:
        _ = (arg, id_reuse_policy, rpc_timeout)
        self.started.append((workflow, id, task_queue))
        return object()


_TEST_TENANT: ContextVar[str | None] = ContextVar("test_notify_tenant", default=None)


class _ContextTenantScope(WorkflowTenantScopePort):
    def format_workflow_id(self, raw_id: str) -> Result[str, DomainError]:
        tid = _TEST_TENANT.get()
        if tid is None:
            return Result.fail(
                AuthorizationError(code="TENANT_CONTEXT_MISSING", message="No active tenant.")
            )
        return Result.ok(f"{tid}:{raw_id}")

    def format_schedule_id(self, raw_id: str) -> Result[str, DomainError]:
        return self.format_workflow_id(raw_id)

    def strip_tenant_prefix(self, scoped_id: str) -> str:
        return scoped_id.split(":", 1)[-1]

    def assert_owned_id(self, scoped_id: str) -> Result[str, DomainError]:
        return Result.ok(scoped_id)

    def scope_visibility_query(self, user_query: str = "") -> Result[str, DomainError]:
        return Result.ok(user_query)


@pytest.mark.unit
async def test_notify_strips_platform_keys_scrubs_secrets() -> None:
    dispatcher = _RecordingDispatcher()
    with bind_platform_notifier(
        dispatcher=dispatcher,
        default_source="energy",
        context_resolver=lambda: NotificationExecutionContext(
            source_service="energy",
            correlation_id="wf-101",
            execution_seed="wf-101:act-1",
        ),
        link_templates={"energy.vee.batch_failed": "/explorer?entityKey=batches&q={batch_id}"},
    ):
        await notify(
            event_type="energy.vee.batch_failed",
            title="Batch failed with Bearer eyJhbGciOiJIUzI1NiJ9.secret.sig",
            message="Upstream rejected password=supersecret",
            severity=NotificationSeverity.HIGH,
            category=AlertCategory.DATA_QUALITY,
            error=ValidationError(
                code="INVALID_OBIS",
                message="Bad token=tok_live_12345 on register",
            ),
            details={
                "batch_id": "bat_99",
                "tenant_id": "ten_must_never_leak",
                "tenantId": "ten_camel_leak",
                "scopeId": "scope_camel",
                "workflowId": "wf-camel",
                "taskQueue": "critical",
                "databaseUrl": "postgresql://u:p@host/db",
                "set-cookie": "sess=xyz",
                "error_code": "SPOOFED_CODE",
                "api_key": "raw-api-key",
            },
        )
    assert len(dispatcher.calls) == 1
    call = dispatcher.calls[0]
    assert call.source_service == "energy"
    assert call.correlation_id == "wf-101"
    assert call.deep_link_path == "/explorer?entityKey=batches&q=bat_99"
    assert call.dedup_key.startswith("auto:")
    assert call.payload is not None
    assert call.payload["batch_id"] == "bat_99"
    assert call.payload["error_code"] == "INVALID_OBIS"
    assert "tok_live_12345" not in str(call.payload["error_message"])
    assert "supersecret" not in call.summary
    assert "eyJhbGciOiJIUzI1NiJ9" not in call.title
    for forbidden in (
        "tenant_id",
        "tenantId",
        "scopeId",
        "workflowId",
        "taskQueue",
        "databaseUrl",
        "set-cookie",
    ):
        assert forbidden not in call.payload
    assert call.payload["api_key"] != "raw-api-key"


@pytest.mark.unit
async def test_notify_extracts_plain_exception_without_traceback() -> None:
    with capture_notifications() as sent:
        await notify(
            event_type="energy.sync.failed",
            title="Sync aborted",
            message="Connector raised unexpected error",
            error=RuntimeError("connection failed secret=my-raw-secret"),
        )
    assert len(sent) == 1
    assert sent[0].details["error_type"] == "RuntimeError"
    assert "my-raw-secret" not in str(sent[0].details["error_message"])
    assert "Traceback" not in str(sent[0].details["error_message"])


@pytest.mark.unit
async def test_notify_computes_retry_stable_idempotency_absorbs_errors() -> None:
    dispatcher = _RecordingDispatcher(
        error=TransientError(code="TEMPORAL_UNAVAILABLE", message="Temporal down")
    )
    with bind_platform_notifier(
        dispatcher=dispatcher,
        default_source="worker",
        context_resolver=lambda: NotificationExecutionContext(
            source_service="energy",
            correlation_id="wf-retry-1",
            execution_seed="wf-retry-1:act-7",
        ),
    ):
        await notify(
            event_type="energy.outage.escalated",
            title="Feeder F1 outage",
            message="5 meters offline",
            details={"feeder": "F1"},
        )
        await notify(
            event_type="energy.outage.escalated",
            title="Feeder F1 outage",
            message="5 meters offline",
            details={"feeder": "F1"},
        )
    assert len(dispatcher.calls) == 2
    assert dispatcher.calls[0].dedup_key == dispatcher.calls[1].dedup_key
    assert dispatcher.calls[0].idempotency_key == dispatcher.calls[1].idempotency_key


@pytest.mark.unit
async def test_notify_enforces_single_tenant_multi_tenant_isolation() -> None:
    starter = _RecordingWorkflowStarter()

    async def _resolve() -> Result[TemporalWorkflowStarterPort, DomainError]:
        return Result.ok(starter)

    dedicated_trigger = TemporalNotificationDispatchTrigger(
        client_resolver=_resolve, workflow_scope=None
    )
    with bind_platform_notifier(dispatcher=dedicated_trigger, default_source="worker"):
        await notify(
            event_type="energy.outage.escalated",
            title="Dedicated outage",
            message="Cell alert",
            severity=NotificationSeverity.CRITICAL,
        )
    assert len(starter.started) == 1
    assert starter.started[0][1].startswith("ntf-")
    assert starter.started[0][2] == WorkflowTaskQueue.CRITICAL.value

    mt_trigger = TemporalNotificationDispatchTrigger(
        client_resolver=_resolve, workflow_scope=_ContextTenantScope()
    )
    with bind_platform_notifier(dispatcher=mt_trigger, default_source="api"):
        # Unbound tenant fails closed — dispatches nothing, raises nothing
        await notify(event_type="energy.test", title="No tenant", message="Should drop")
        assert len(starter.started) == 1

        tok = _TEST_TENANT.set("ten_west")
        try:
            await notify(
                event_type="energy.test",
                title="Tenant alert",
                message="Isolated to ten_west",
                severity=NotificationSeverity.HIGH,
            )
        finally:
            _TEST_TENANT.reset(tok)
    assert len(starter.started) == 2
    assert starter.started[1][1].startswith("ten_west:ntf-")
    assert starter.started[1][2] == WorkflowTaskQueue.DEFAULT.value


@pytest.mark.unit
async def test_notify_rejects_empty_required_fields() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        await notify(event_type="  ", title="T", message="M")
    with pytest.raises(ValueError, match="<="):
        await notify(event_type="e" * 129, title="T", message="M")


@pytest.mark.unit
async def test_notify_handles_unconfigured_backend_safely() -> None:
    await notify(event_type="energy.noop", title="Unbound", message="Safe noop")


@pytest.mark.unit
async def test_notify_blocks_deterministic_workflow_context() -> None:
    dispatcher = _RecordingDispatcher()
    with (
        bind_platform_notifier(
            dispatcher=dispatcher,
            default_source="worker",
            context_resolver=lambda: NotificationExecutionContext(in_deterministic_workflow=True),
        ),
        pytest.raises(RuntimeError, match="deterministic Temporal workflow"),
    ):
        await notify(event_type="energy.bad", title="In WF", message="Forbidden")


@pytest.mark.unit
async def test_capture_notifications_isolates_concurrent_tasks() -> None:
    async def _task(label: str) -> list[str]:
        with capture_notifications() as sink:
            await asyncio.sleep(0)
            await notify(event_type=f"evt.{label}", title=label, message=f"msg {label}")
            return [n.event_type for n in sink]

    a_events, b_events = await asyncio.gather(_task("alpha"), _task("beta"))
    assert a_events == ["evt.alpha"]
    assert b_events == ["evt.beta"]
