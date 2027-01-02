"""SRP unit tests for NotificationActivities and TemporalNotificationDispatchTrigger."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError

from notification import (
    AlertCategory,
    ChannelDeliveryContext,
    ChannelDeliveryReceipt,
    CompileNotificationUseCase,
    DeliverNotificationChannelUseCase,
    DeliveryStatus,
    Jinja2TemplateRenderer,
    NotificationActivities,
    NotificationChannel,
    NotificationDeliveryError,
    NotificationDispatchWorkflowInput,
    NotificationRoute,
    NotificationSeverity,
    NotificationTerminalDeliveryError,
)
from notification.temporal.contracts import (
    CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME,
    NOTIFICATION_DISPATCH_WORKFLOW_NAME,
    DeliverChannelActivityInput,
)
from notification.temporal.trigger import (
    TemporalNotificationDispatchTrigger,
    TemporalWorkflowStarterPort,
)
from seedwork import DomainError, Result, TransientError, ValidationError
from temporal import WorkflowTaskQueue

from ._notification_fakes import MemoryNotificationState, MemoryNotificationUow, make_delivery


class _OutcomeStrategy:
    def __init__(self, outcome: Result[ChannelDeliveryReceipt, DomainError]) -> None:
        self._outcome = outcome

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        _ = context
        return self._outcome


class _FakeTemporalClient:
    def __init__(self, *, error: Exception | None = None) -> None:
        self._error = error
        self.started: list[tuple[str, str, str, object]] = []

    async def start_workflow(
        self,
        workflow: str,
        arg: object,
        *,
        id: str,
        task_queue: str,
        id_reuse_policy: WorkflowIDReusePolicy,
        rpc_timeout: timedelta | None = None,
    ) -> object:
        _ = (id_reuse_policy, rpc_timeout)
        self.started.append((workflow, id, task_queue, arg))
        if self._error is not None:
            raise self._error
        return id


class _StaticScope:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    def format_workflow_id(self, raw_id: str) -> Result[str, DomainError]:
        if self._fail:
            return Result.fail(ValidationError(code="INVALID_SCOPE", message="bad scope"))
        return Result.ok(f"scoped:{raw_id}")

    def format_schedule_id(self, raw_id: str) -> Result[str, DomainError]:
        return self.format_workflow_id(raw_id)

    def strip_tenant_prefix(self, scoped_id: str) -> str:
        return scoped_id.removeprefix("scoped:")

    def assert_owned_id(self, scoped_id: str) -> Result[str, DomainError]:
        return Result.ok(scoped_id)

    def scope_visibility_query(self, user_query: str = "") -> Result[str, DomainError]:
        return Result.ok(user_query)


@pytest.mark.unit
async def test_notification_activities_compile_deliver_outcomes() -> None:
    state = MemoryNotificationState()
    state.routes["rt_1"] = NotificationRoute(
        id="rt_1",
        name="Slack",
        event_type="grid.alert",
        channel=NotificationChannel.SLACK,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        secret_ref="slack-sec",
    )
    compile_uc = CompileNotificationUseCase(
        uow_factory=lambda: MemoryNotificationUow(state),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
    )
    ok_deliver = DeliverNotificationChannelUseCase(
        uow_factory=lambda: MemoryNotificationUow(state),
        strategies={
            NotificationChannel.SLACK: _OutcomeStrategy(
                Result.ok(ChannelDeliveryReceipt(http_status=200, external_message_id="ext-1"))
            )
        },
    )
    acts = NotificationActivities(compile_use_case=compile_uc, deliver_use_case=ok_deliver)

    with pytest.raises(ApplicationError):
        await acts.compile_notification(
            NotificationDispatchWorkflowInput(category="BOGUS", severity="HIGH")
        )
    with pytest.raises(ApplicationError):
        await acts.compile_notification(
            NotificationDispatchWorkflowInput(category="SYSTEM", severity="BOGUS")
        )

    compiled = await acts.compile_notification(
        NotificationDispatchWorkflowInput(
            event_type="grid.alert",
            category=AlertCategory.SYSTEM.value,
            severity=NotificationSeverity.HIGH.value,
            title="Alert",
            summary="Body",
            dedup_key="k1",
            idempotency_key="idem-act-1",
            source_service="svc",
        )
    )
    assert compiled.matched_route_count == 1
    assert compiled.notification_id is not None
    delivery_id = compiled.pending_delivery_ids[0]

    delivered = await acts.deliver_notification_channel(
        DeliverChannelActivityInput(delivery_id=delivery_id)
    )
    assert delivered.status == DeliveryStatus.DELIVERED.value
    assert delivered.http_status == 200

    state.deliveries["del_term"] = make_delivery(
        "del_term", notification_id=compiled.notification_id, route_id="rt_1"
    )
    term_acts = NotificationActivities(
        compile_use_case=compile_uc,
        deliver_use_case=DeliverNotificationChannelUseCase(
            uow_factory=lambda: MemoryNotificationUow(state),
            strategies={
                NotificationChannel.SLACK: _OutcomeStrategy(
                    Result.fail(
                        NotificationTerminalDeliveryError(
                            code="SLACK_HTTP_400", message="bad payload", http_status=400
                        )
                    )
                )
            },
        ),
    )
    term_out = await term_acts.deliver_notification_channel(
        DeliverChannelActivityInput(delivery_id="del_term")
    )
    assert term_out.status == DeliveryStatus.FAILED.value
    assert term_out.http_status == 400

    state.deliveries["del_retry"] = make_delivery(
        "del_retry", notification_id=compiled.notification_id, route_id="rt_1"
    )
    retry_acts = NotificationActivities(
        compile_use_case=compile_uc,
        deliver_use_case=DeliverNotificationChannelUseCase(
            uow_factory=lambda: MemoryNotificationUow(state),
            strategies={
                NotificationChannel.SLACK: _OutcomeStrategy(
                    Result.fail(
                        NotificationDeliveryError(
                            code="SLACK_HTTP_503", message="retry", http_status=503
                        )
                    )
                )
            },
        ),
    )
    with pytest.raises(ApplicationError):
        await retry_acts.deliver_notification_channel(
            DeliverChannelActivityInput(delivery_id="del_retry")
        )


@pytest.mark.unit
async def test_temporal_dispatch_trigger_routes_queues_handles_errors() -> None:
    client = _FakeTemporalClient()

    async def _resolve_ok() -> Result[TemporalWorkflowStarterPort, DomainError]:
        return Result.ok(client)

    trigger = TemporalNotificationDispatchTrigger(
        client_resolver=_resolve_ok,
        workflow_scope=_StaticScope(),
    )
    crit_id = (
        await trigger.dispatch(
            event_type="grid.outage",
            category=AlertCategory.OUTAGE,
            severity=NotificationSeverity.CRITICAL,
            title="Outage",
            summary="Major",
            dedup_key="f1",
            idempotency_key="abc123",
            source_service="worker",
            payload={"count": 5, "meta": ["x"]},
        )
    ).unwrap()
    assert crit_id == "scoped:ntf-abc123"
    assert client.started[0][0] == CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME
    assert client.started[0][2] == WorkflowTaskQueue.CRITICAL.value
    wf_arg = client.started[0][3]
    assert isinstance(wf_arg, NotificationDispatchWorkflowInput)
    assert wf_arg.payload["meta"] == "['x']"

    retry_id = (
        await trigger.dispatch_delivery_retry(
            delivery_id="del_9", severity=NotificationSeverity.WARNING
        )
    ).unwrap()
    assert retry_id.startswith("scoped:ntf-retry-del_9-")
    assert client.started[1][0] == NOTIFICATION_DISPATCH_WORKFLOW_NAME
    assert client.started[1][2] == WorkflowTaskQueue.DEFAULT.value

    bad_scope_trigger = TemporalNotificationDispatchTrigger(
        client_resolver=_resolve_ok,
        workflow_scope=_StaticScope(fail=True),
    )
    assert (
        await bad_scope_trigger.dispatch(
            event_type="grid.outage",
            category=AlertCategory.OUTAGE,
            severity=NotificationSeverity.INFO,
            title="X",
            summary="Y",
            dedup_key="f1",
            idempotency_key="k",
            source_service="worker",
        )
    ).unwrap_err().code == "INVALID_SCOPE"
    assert (
        await bad_scope_trigger.dispatch_delivery_retry(
            delivery_id="del_9", severity=NotificationSeverity.INFO
        )
    ).unwrap_err().code == "INVALID_SCOPE"

    already_client = _FakeTemporalClient(
        error=WorkflowAlreadyStartedError("ntf-dup", "NotificationDispatchWorkflow")
    )

    async def _resolve_already() -> Result[TemporalWorkflowStarterPort, DomainError]:
        return Result.ok(already_client)

    dup_trigger = TemporalNotificationDispatchTrigger(client_resolver=_resolve_already)
    assert (
        await dup_trigger.dispatch(
            event_type="grid.outage",
            category=AlertCategory.OUTAGE,
            severity=NotificationSeverity.INFO,
            title="Dup",
            summary="Dup",
            dedup_key="f1",
            idempotency_key="dup1",
            source_service="worker",
        )
    ).unwrap() == "ntf-dup1"

    timeout_client = _FakeTemporalClient(error=TimeoutError("rpc timeout"))

    async def _resolve_timeout() -> Result[TemporalWorkflowStarterPort, DomainError]:
        return Result.ok(timeout_client)

    timeout_trigger = TemporalNotificationDispatchTrigger(client_resolver=_resolve_timeout)
    assert (
        await timeout_trigger.dispatch_delivery_retry(
            delivery_id="del_1", severity=NotificationSeverity.HIGH
        )
    ).unwrap_err().code == "TEMPORAL_UNAVAILABLE"

    async def _resolve_err() -> Result[TemporalWorkflowStarterPort, DomainError]:
        return Result.fail(TransientError(code="CLIENT_DOWN", message="down"))

    err_trigger = TemporalNotificationDispatchTrigger(client_resolver=_resolve_err)
    assert (
        await err_trigger.dispatch_delivery_retry(
            delivery_id="del_1", severity=NotificationSeverity.HIGH
        )
    ).unwrap_err().code == "CLIENT_DOWN"
