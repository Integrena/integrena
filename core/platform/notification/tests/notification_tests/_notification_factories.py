"""Typed fixture factories for notification unit tests."""

from __future__ import annotations

from datetime import UTC, datetime

from notification import (
    AlertCategory,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationRecord,
    NotificationSeverity,
)


def make_record(
    nid: str = "ntf_1",
    *,
    event_type: str = "grid.outage.feeder",
    title: str = "Feeder Outage",
    created_at: datetime | None = None,
) -> NotificationRecord:
    return NotificationRecord(
        id=nid,
        event_type=event_type,
        category=AlertCategory.OUTAGE,
        severity=NotificationSeverity.CRITICAL,
        title=title,
        body="Feeder 12 offline",
        dedup_key="feeder:12",
        idempotency_key=f"idem-{nid}",
        source_service="outage-worker",
        correlation_id="corr-1",
        deep_link_path="/outages/12",
        payload={},
        target_audiences=("*",),
        recipient_subject=None,
        suppressed_count=0,
        created_at=created_at or datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
    )


def make_delivery(
    delivery_id: str,
    *,
    notification_id: str = "ntf_1",
    route_id: str | None = None,
    channel: NotificationChannel = NotificationChannel.SLACK,
    status: DeliveryStatus = DeliveryStatus.PENDING,
) -> NotificationDelivery:
    return NotificationDelivery(
        id=delivery_id,
        notification_id=notification_id,
        route_id=route_id,
        route_name="Test Route",
        channel=channel,
        status=status,
        attempt_count=0,
        http_status=None,
        error_code=None,
        error_message=None,
        external_message_id=None,
        last_attempt_at=None,
        delivered_at=None,
        created_at=datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
    )
