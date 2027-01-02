"""SRP unit tests for notification domain validation, inbox, preferences, and admin services."""

from __future__ import annotations

import pytest

from notification import (
    AlertCategory,
    DeliveryStatus,
    NotificationAdminService,
    NotificationChannel,
    NotificationInboxService,
    NotificationPreferenceService,
    NotificationRoute,
    NotificationSeverity,
    UpdateUserPreferenceCommand,
    UpsertNotificationRouteCommand,
    validate_route_channel_config,
)
from notification.application.services import (
    AcknowledgeNotificationCommand,
    ListDeliveriesQuery,
    ListInboxQuery,
    MarkAllNotificationsReadCommand,
    MarkNotificationReadCommand,
    SendTestNotificationCommand,
)
from notification.domain import build_notification_idempotency_key
from seedwork import DomainError, JsonDict, Result

from ._notification_fakes import (
    MemoryNotificationState,
    MemoryNotificationUow,
    make_delivery,
    make_record,
)


class _FakeDispatcher:
    def __init__(self) -> None:
        self.dispatched: list[str] = []
        self.retried: list[tuple[str, NotificationSeverity]] = []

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
        _ = (
            category,
            severity,
            title,
            summary,
            dedup_key,
            source_service,
            trace_id,
            correlation_id,
            deep_link_path,
            payload,
            recipient_subject,
        )
        self.dispatched.append(event_type)
        return Result.ok(f"ntf-{idempotency_key[:16]}")

    async def dispatch_delivery_retry(
        self, *, delivery_id: str, severity: NotificationSeverity
    ) -> Result[str, DomainError]:
        self.retried.append((delivery_id, severity))
        return Result.ok(f"ntf-retry-{delivery_id}")


@pytest.mark.unit
def test_validate_route_channel_config_email_webhook_secret_invariants() -> None:
    key = build_notification_idempotency_key(
        event_type=" grid.alert ", dedup_key=" k1 ", seed_token=" s1 "
    )
    assert len(key) == 64

    assert (
        validate_route_channel_config(
            channel=NotificationChannel.IN_APP,
            endpoint_url=None,
            secret_ref=None,
            channel_config={"nested": [{"api_key": "leak"}]},
            cooldown_seconds=60,
        )
        .unwrap_err()
        .code
        == "SECRET_KEY_FORBIDDEN_IN_CHANNEL_CONFIG"
    )
    assert (
        validate_route_channel_config(
            channel=NotificationChannel.SLACK,
            endpoint_url=None,
            secret_ref="   ",
            channel_config={},
            cooldown_seconds=60,
        )
        .unwrap_err()
        .code
        == "MISSING_SECRET_REF"
    )
    assert (
        validate_route_channel_config(
            channel=NotificationChannel.WEBHOOK,
            endpoint_url="",
            secret_ref="wh-secret",
            channel_config={},
            cooldown_seconds=60,
        )
        .unwrap_err()
        .code
        == "MISSING_WEBHOOK_ENDPOINT"
    )
    assert (
        validate_route_channel_config(
            channel=NotificationChannel.EMAIL,
            endpoint_url=None,
            secret_ref=None,
            channel_config={"smtp_port": 587, "to_addresses": ["ops@example.com"]},
            cooldown_seconds=60,
        )
        .unwrap_err()
        .code
        == "MISSING_SMTP_HOST"
    )
    assert (
        validate_route_channel_config(
            channel=NotificationChannel.EMAIL,
            endpoint_url=None,
            secret_ref=None,
            channel_config={
                "smtp_host": "smtp.example.internal",
                "smtp_port": 70000,
                "to_addresses": ["ops@example.com"],
            },
            cooldown_seconds=60,
        )
        .unwrap_err()
        .code
        == "INVALID_SMTP_PORT"
    )
    assert (
        validate_route_channel_config(
            channel=NotificationChannel.EMAIL,
            endpoint_url=None,
            secret_ref=None,
            channel_config={
                "smtp_host": "smtp.example.internal",
                "smtp_port": 587,
                "to_addresses": [],
            },
            cooldown_seconds=60,
        )
        .unwrap_err()
        .code
        == "MISSING_EMAIL_RECIPIENTS"
    )
    assert validate_route_channel_config(
        channel=NotificationChannel.EMAIL,
        endpoint_url=None,
        secret_ref=None,
        channel_config={
            "smtp_host": "smtp.example.internal",
            "smtp_port": 587,
            "to_addresses": ["ops@example.com"],
        },
        cooldown_seconds=60,
    ).is_ok


@pytest.mark.unit
async def test_inbox_service_reads_marks_acknowledges() -> None:
    state = MemoryNotificationState()
    state.records["ntf_1"] = make_record("ntf_1")
    svc = NotificationInboxService(uow_factory=lambda: MemoryNotificationUow(state))

    page = (
        await svc.list_inbox(ListInboxQuery(user_subject="u1", user_audiences=("ops",)))
    ).unwrap()
    assert page.total == 1
    assert page.unread_count == 1
    assert (await svc.unread_count(user_subject="u1", user_audiences=("ops",))).unwrap() == 1
    assert (
        await svc.mark_read(MarkNotificationReadCommand("missing", "u1"))
    ).unwrap_err().code == "NOTIFICATION_NOT_FOUND"
    assert (await svc.mark_read(MarkNotificationReadCommand("ntf_1", "u1"))).unwrap() is True
    assert (
        await svc.mark_all_read(MarkAllNotificationsReadCommand("u1", ("ops",)))
    ).unwrap().unread_count == 0
    assert (
        await svc.acknowledge(AcknowledgeNotificationCommand("missing", "u1"))
    ).unwrap_err().code == "NOTIFICATION_NOT_FOUND"
    assert (await svc.acknowledge(AcknowledgeNotificationCommand("ntf_1", "u1"))).unwrap() is True


@pytest.mark.unit
async def test_preference_service_validates_updates_lists() -> None:
    state = MemoryNotificationState()
    state.routes["r1"] = NotificationRoute(
        id="r1",
        name="Safety Lock",
        event_type="grid.outage.feeder",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.CRITICAL,
        target_audiences=("*",),
        non_suppressible=True,
    )
    svc = NotificationPreferenceService(uow_factory=lambda: MemoryNotificationUow(state))
    assert (
        await svc.validate_preference_mutation(
            UpdateUserPreferenceCommand("u1", "   ", NotificationChannel.IN_APP, False)
        )
    ).unwrap_err().code == "INVALID_EVENT_TYPE"
    assert (
        await svc.validate_preference_mutation(
            UpdateUserPreferenceCommand(
                "u1", "grid.outage.feeder", NotificationChannel.IN_APP, False
            )
        )
    ).unwrap_err().code == "NON_SUPPRESSIBLE_ALERT_LOCKED"
    assert (
        await svc.validate_preference_mutation(
            UpdateUserPreferenceCommand(
                "u1", "grid.outage.feeder", NotificationChannel.IN_APP, True
            )
        )
    ).unwrap() == "grid.outage.feeder"
    assert (
        await svc.update_preference(
            UpdateUserPreferenceCommand("u1", " ", NotificationChannel.IN_APP, True)
        )
    ).unwrap_err().code == "INVALID_EVENT_TYPE"
    saved = (
        await svc.update_preference(
            UpdateUserPreferenceCommand(
                "u1", "grid.outage.feeder", NotificationChannel.IN_APP, True
            )
        )
    ).unwrap()
    assert saved.enabled is True
    assert len((await svc.list_for_user("u1")).unwrap()) == 1


@pytest.mark.unit
async def test_admin_service_routes_deliveries_retries_test_send() -> None:
    state = MemoryNotificationState()
    dispatcher = _FakeDispatcher()
    svc = NotificationAdminService(
        uow_factory=lambda: MemoryNotificationUow(state), dispatcher=dispatcher
    )
    no_disp_svc = NotificationAdminService(uow_factory=lambda: MemoryNotificationUow(state))

    bad_cmd = UpsertNotificationRouteCommand(
        name="",
        event_type="",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.INFO,
    )
    assert svc.validate_route_command(bad_cmd).unwrap_err().code == "INVALID_NOTIFICATION_ROUTE"

    ok_cmd = UpsertNotificationRouteCommand(
        name="Ops Slack",
        event_type="grid.outage.feeder",
        channel=NotificationChannel.SLACK,
        min_severity=NotificationSeverity.HIGH,
        secret_ref="slack-ops",
    )
    assert svc.validate_route_command(ok_cmd).is_ok
    created = (await svc.upsert_route(ok_cmd)).unwrap()
    assert len((await svc.list_routes()).unwrap()) == 1
    assert (await svc.get_route("   ")).unwrap_err().code == "INVALID_NOTIFICATION_ROUTE"
    assert (await svc.get_route(created.id)).unwrap() == created
    assert (await svc.update_route("  ", ok_cmd)).unwrap_err().code == "INVALID_NOTIFICATION_ROUTE"
    assert (
        await svc.update_route("missing", ok_cmd)
    ).unwrap_err().code == "NOTIFICATION_ROUTE_NOT_FOUND"
    updated = (
        await svc.upsert_route(
            UpsertNotificationRouteCommand(
                route_id=created.id,
                name="Ops Slack V2",
                event_type="grid.outage.feeder",
                channel=NotificationChannel.SLACK,
                min_severity=NotificationSeverity.CRITICAL,
                secret_ref="slack-ops",
            )
        )
    ).unwrap()
    assert updated.name == "Ops Slack V2"
    assert (await svc.delete_route("missing")).unwrap_err().code == "NOTIFICATION_ROUTE_NOT_FOUND"
    assert (await svc.delete_route(created.id)).unwrap() is True

    state.records["ntf_1"] = make_record("ntf_1")
    state.deliveries["d_inapp"] = make_delivery(
        "d_inapp", channel=NotificationChannel.IN_APP, status=DeliveryStatus.FAILED
    )
    state.deliveries["d_done"] = make_delivery(
        "d_done", channel=NotificationChannel.SLACK, status=DeliveryStatus.DELIVERED
    )
    state.deliveries["d_fail"] = make_delivery(
        "d_fail", channel=NotificationChannel.SLACK, status=DeliveryStatus.FAILED
    )
    assert (await svc.list_deliveries(ListDeliveriesQuery())).unwrap().total == 3
    assert (
        await no_disp_svc.retry_delivery("d_fail")
    ).unwrap_err().code == "NOTIFICATION_DISPATCHER_UNAVAILABLE"
    assert (
        await svc.retry_delivery("missing")
    ).unwrap_err().code == "NOTIFICATION_DELIVERY_NOT_FOUND"
    assert (
        await svc.retry_delivery("d_inapp")
    ).unwrap_err().code == "NOTIFICATION_DELIVERY_NOT_RETRYABLE"
    assert (
        await svc.retry_delivery("d_done")
    ).unwrap_err().code == "NOTIFICATION_DELIVERY_NOT_RETRYABLE"
    assert (await svc.retry_delivery("d_fail")).unwrap() == "ntf-retry-d_fail"

    test_cmd = SendTestNotificationCommand(
        event_type="ops.test",
        severity=NotificationSeverity.INFO,
        title="",
        summary="",
        actor_subject="admin",
    )
    assert (
        await no_disp_svc.send_test_notification(test_cmd)
    ).unwrap_err().code == "NOTIFICATION_DISPATCHER_UNAVAILABLE"
    assert (await svc.send_test_notification(test_cmd)).is_ok
