"""Zero-mock unit tests for facade deep-link resolution, truncation, and error authority."""

from __future__ import annotations

from typing import cast

import pytest

from notification import (
    AlertCategory,
    BusinessDetailValue,
    NotificationSeverity,
    capture_notifications,
    notify,
)
from notification.facade import bind_platform_notifier
from notification.facade._sanitize import resolve_deep_link
from seedwork import DomainError, JsonDict, Result


class _SinkDispatcher:
    def __init__(self) -> None:
        self.payloads: list[JsonDict] = []
        self.links: list[str | None] = []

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
            event_type,
            category,
            severity,
            title,
            summary,
            dedup_key,
            idempotency_key,
            source_service,
            trace_id,
            correlation_id,
            recipient_subject,
        )
        self.links.append(deep_link_path)
        self.payloads.append(dict(payload or {}))
        return Result.ok("opaque")

    async def dispatch_delivery_retry(
        self, *, delivery_id: str, severity: NotificationSeverity
    ) -> Result[str, DomainError]:
        _ = (delivery_id, severity)
        return Result.ok("opaque")


@pytest.mark.unit
def test_resolve_deep_link_encodes_values_rejects_unsafe_urls() -> None:
    templates = {
        "evt.ok": "/explorer?entityKey=meter_events&q={cluster_ref}",
        "evt.evil_scheme": "https://evil.example/{id}",
        "evt.proto_rel": "//evil.example/{id}",
    }
    assert (
        resolve_deep_link("evt.ok", {"cluster_ref": "FDR 1/A"}, templates)
        == "/explorer?entityKey=meter_events&q=FDR%201%2FA"
    )
    assert resolve_deep_link("evt.ok", {"cluster_ref": ""}, templates) == (
        "/explorer?entityKey=meter_events"
    )
    assert resolve_deep_link("evt.evil_scheme", {"id": "1"}, templates) is None
    assert resolve_deep_link("evt.proto_rel", {"id": "1"}, templates) is None


@pytest.mark.unit
async def test_notify_reserves_error_slots_caps_total_detail_keys() -> None:
    dispatcher = _SinkDispatcher()
    details = cast(
        "dict[str, BusinessDetailValue]",
        {f"k{i}": i for i in range(40)},
    )
    with bind_platform_notifier(dispatcher=dispatcher, default_source="energy"):
        await notify(
            event_type="energy.cap.test",
            title="Too many keys",
            message="Verify cap",
            error=RuntimeError("boom"),
            details=details,
        )
    assert len(dispatcher.payloads) == 1
    assert len(dispatcher.payloads[0]) == 32
    assert dispatcher.payloads[0]["error_type"] == "RuntimeError"
    assert dispatcher.payloads[0]["error_message"] == "boom"


@pytest.mark.unit
async def test_notify_drops_non_finite_floats_non_scalar_objects() -> None:
    with capture_notifications() as sent:
        await notify(
            event_type="energy.metrics.bad",
            title="Metric anomaly",
            message="Invalid payload fields filtered",
            details=cast(
                "dict[str, BusinessDetailValue]",
                {
                    "valid_num": 42.5,
                    "bad_nan": float("nan"),
                    "bad_inf": float("inf"),
                    "bad_obj": object(),
                },
            ),
        )
    assert len(sent) == 1
    assert dict(sent[0].details) == {"valid_num": 42.5}
