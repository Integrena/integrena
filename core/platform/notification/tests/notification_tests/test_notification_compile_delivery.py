"""SRP unit tests for notification compile, channel delivery error paths, and retention."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from notification import (
    AlertCategory,
    ChannelDeliveryContext,
    ChannelDeliveryReceipt,
    CompileNotificationCommand,
    CompileNotificationUseCase,
    DeliverNotificationChannelCommand,
    DeliverNotificationChannelUseCase,
    DeliveryStatus,
    Jinja2TemplateRenderer,
    NotificationChannel,
    NotificationDeliveryError,
    NotificationRetentionService,
    NotificationRoute,
    NotificationSeverity,
    NotificationTemplate,
    UserNotificationPreference,
)
from seedwork import DomainError, Result

from ._notification_fakes import (
    MemoryNotificationState,
    MemoryNotificationUow,
    make_delivery,
    make_record,
)


class _FailingStrategy:
    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]:
        _ = context
        return Result.fail(
            NotificationDeliveryError(
                code="WEBHOOK_HTTP_503",
                message="upstream failed with secret=raw-token",
                http_status=503,
            )
        )


@pytest.mark.unit
async def test_retention_validation_deliver_channel_error_paths() -> None:
    state = MemoryNotificationState()
    state.cooldown_buckets_to_purge = 3
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    state.records["old"] = make_record("old", created_at=now - timedelta(days=120))
    ret = NotificationRetentionService(
        uow_factory=lambda: MemoryNotificationUow(state), clock=lambda: now
    )
    assert (await ret.purge_expired(retention_days=0)).unwrap_err().code == "INVALID_RETENTION_DAYS"
    assert (
        await ret.purge_expired(cooldown_retention_days=0)
    ).unwrap_err().code == "INVALID_COOLDOWN_RETENTION_DAYS"
    assert (await ret.purge_expired(batch_size=0)).unwrap_err().code == "INVALID_BATCH_SIZE"
    summary = (await ret.purge_expired(batch_size=2, yield_seconds=0.0)).unwrap()
    assert summary.deleted_records == 1
    assert summary.deleted_cooldown_buckets == 3

    deliver_uc = DeliverNotificationChannelUseCase(
        uow_factory=lambda: MemoryNotificationUow(state),
        strategies={NotificationChannel.WEBHOOK: _FailingStrategy()},
        text_scrubber=lambda s: s.replace("raw-token", "[REDACTED]"),
        clock=lambda: now,
    )
    assert (
        await deliver_uc.execute(DeliverNotificationChannelCommand("missing"))
    ).unwrap_err().code == "NOTIFICATION_DELIVERY_NOT_FOUND"
    state.deliveries["d_done"] = make_delivery("d_done", status=DeliveryStatus.DELIVERED)
    assert (
        await deliver_uc.execute(DeliverNotificationChannelCommand("d_done"))
    ).unwrap().id == "d_done"
    state.deliveries["d_orphan"] = make_delivery("d_orphan", notification_id="no_rec")
    assert (
        await deliver_uc.execute(DeliverNotificationChannelCommand("d_orphan"))
    ).unwrap_err().code == "NOTIFICATION_RECORD_NOT_FOUND"

    state.records["ntf_1"] = make_record("ntf_1", created_at=now)
    state.deliveries["d_no_strat"] = make_delivery(
        "d_no_strat", channel=NotificationChannel.PAGERDUTY
    )
    assert (
        await deliver_uc.execute(DeliverNotificationChannelCommand("d_no_strat"))
    ).unwrap_err().code == "CHANNEL_STRATEGY_UNAVAILABLE"

    state.deliveries["d_fail"] = make_delivery("d_fail", channel=NotificationChannel.WEBHOOK)
    fail_res = await deliver_uc.execute(DeliverNotificationChannelCommand("d_fail"))
    assert fail_res.unwrap_err().code == "WEBHOOK_HTTP_503"
    assert state.deliveries["d_fail"].error_message == "upstream failed with secret=[REDACTED]"


@pytest.mark.unit
async def test_compile_notification_handles_idempotency_optout_bad_templates() -> None:
    state = MemoryNotificationState()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    uc = CompileNotificationUseCase(
        uow_factory=lambda: MemoryNotificationUow(state),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: now,
    )

    no_route = (
        await uc.execute(
            CompileNotificationCommand(
                event_type="unmatched.event",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.INFO,
                title="T",
                summary="S",
                dedup_key="d1",
                idempotency_key="idem-none",
                source_service="svc",
            )
        )
    ).unwrap()
    assert no_route.notification_id is None
    assert no_route.matched_route_count == 0

    state.routes["rt_opt"] = NotificationRoute(
        id="rt_opt",
        name="Opt",
        event_type="grid.warn",
        channel=NotificationChannel.SLACK,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        secret_ref="s",
        cooldown_seconds=0,
    )
    state.preferences[("u1", "grid.warn", NotificationChannel.SLACK)] = UserNotificationPreference(
        user_subject="u1",
        event_type="grid.warn",
        channel=NotificationChannel.SLACK,
        enabled=False,
    )
    suppressed = (
        await uc.execute(
            CompileNotificationCommand(
                event_type="grid.warn",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.HIGH,
                title="T",
                summary="S",
                dedup_key="d2",
                idempotency_key="idem-optout",
                source_service="svc",
                recipient_subject="u1",
            )
        )
    ).unwrap()
    assert suppressed.suppressed_route_count == 1

    state.templates[("grid.warn", NotificationChannel.SLACK)] = NotificationTemplate(
        id="tmpl1",
        event_type="grid.warn",
        channel=NotificationChannel.SLACK,
        subject_template="{{ unclosed",
        body_template="ok",
    )
    assert (
        await uc.execute(
            CompileNotificationCommand(
                event_type="grid.warn",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.HIGH,
                title="T",
                summary="S",
                dedup_key="d3",
                idempotency_key="idem-badsubj",
                source_service="svc",
            )
        )
    ).is_err

    state.templates[("grid.warn", NotificationChannel.SLACK)] = NotificationTemplate(
        id="tmpl1",
        event_type="grid.warn",
        channel=NotificationChannel.SLACK,
        subject_template="ok",
        body_template="{{ unclosed",
    )
    assert (
        await uc.execute(
            CompileNotificationCommand(
                event_type="grid.warn",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.HIGH,
                title="T",
                summary="S",
                dedup_key="d4",
                idempotency_key="idem-badbody",
                source_service="svc",
            )
        )
    ).is_err

    del state.templates[("grid.warn", NotificationChannel.SLACK)]
    first = (
        await uc.execute(
            CompileNotificationCommand(
                event_type="grid.warn",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.HIGH,
                title="T",
                summary="S",
                dedup_key="d5",
                idempotency_key="idem-replay",
                source_service="svc",
            )
        )
    ).unwrap()
    replay = (
        await uc.execute(
            CompileNotificationCommand(
                event_type="grid.warn",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.HIGH,
                title="T",
                summary="S",
                dedup_key="d5",
                idempotency_key="idem-replay",
                source_service="svc",
            )
        )
    ).unwrap()
    assert replay.notification_id == first.notification_id
    assert replay.pending_delivery_ids == first.pending_delivery_ids


@pytest.mark.unit
async def test_compile_notification_replays_on_concurrent_insert_race() -> None:
    state = MemoryNotificationState()
    state.simulate_idempotency_race = True
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    state.routes["rt_race"] = NotificationRoute(
        id="rt_race",
        name="Race Route",
        event_type="grid.race",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        cooldown_seconds=0,
    )
    uc = CompileNotificationUseCase(
        uow_factory=lambda: MemoryNotificationUow(state),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: now,
    )
    res = (
        await uc.execute(
            CompileNotificationCommand(
                event_type="grid.race",
                category=AlertCategory.SYSTEM,
                severity=NotificationSeverity.HIGH,
                title="Race Alert",
                summary="Concurrent insert replay",
                dedup_key="race:1",
                idempotency_key="idem-race",
                source_service="svc",
            )
        )
    ).unwrap()
    assert res.notification_id is not None
    assert res.suppressed_route_count == 0
    assert res.pending_delivery_ids == ()
