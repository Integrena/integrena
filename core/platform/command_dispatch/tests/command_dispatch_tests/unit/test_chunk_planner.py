"""Unit tests for Root-1 command_dispatch.chunk_planner pure helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from command_dispatch.chunk_planner import (
    DEFAULT_TASK_QUEUE,
    UNBOUND_TARGET_BUCKET,
    VendorItemGroup,
    compute_wake_sleep_seconds,
    group_items_by_vendor,
    is_deadline_expired,
    resolve_egress_queue,
)


@dataclass(frozen=True)
class _CommandItem:
    item_id: str
    vendor: str | None


@pytest.mark.unit
def test_group_items_by_vendor_partitions_sorted_buckets() -> None:
    items = (
        _CommandItem(item_id="c1", vendor=" Zonos "),
        _CommandItem(item_id="c2", vendor="itron"),
        _CommandItem(item_id="c3", vendor="ZONOS"),
    )
    groups = group_items_by_vendor(
        items,
        id_fn=lambda item: item.item_id,
        vendor_fn=lambda item: item.vendor,
    )
    assert groups == (
        VendorItemGroup(vendor="itron", item_ids=("c2",)),
        VendorItemGroup(vendor="zonos", item_ids=("c1", "c3")),
    )


@pytest.mark.unit
def test_group_items_by_vendor_routes_missing_vendor_to_unbound_bucket() -> None:
    items = (
        _CommandItem(item_id="c1", vendor=None),
        _CommandItem(item_id="c2", vendor="   "),
        _CommandItem(item_id="c3", vendor="zonos"),
    )
    groups = group_items_by_vendor(
        items,
        id_fn=lambda item: item.item_id,
        vendor_fn=lambda item: item.vendor,
    )
    assert groups == (
        VendorItemGroup(vendor=UNBOUND_TARGET_BUCKET, item_ids=("c1", "c2")),
        VendorItemGroup(vendor="zonos", item_ids=("c3",)),
    )


@pytest.mark.unit
def test_resolve_egress_queue_maps_vendor_to_egress_prefix() -> None:
    assert resolve_egress_queue("  Zonos ") == "egress.zonos"
    assert resolve_egress_queue("itron", egress_prefix="out.") == "out.itron"


@pytest.mark.unit
def test_resolve_egress_queue_routes_unbound_to_default_queue() -> None:
    assert resolve_egress_queue("") == DEFAULT_TASK_QUEUE
    assert resolve_egress_queue("   ") == DEFAULT_TASK_QUEUE
    assert resolve_egress_queue(UNBOUND_TARGET_BUCKET) == DEFAULT_TASK_QUEUE


@pytest.mark.unit
def test_compute_wake_sleep_seconds_enforces_lower_bound() -> None:
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    assert compute_wake_sleep_seconds("2026-12-01T12:00:45+00:00", now_utc=now) == 45.0
    assert compute_wake_sleep_seconds("2026-12-01T11:59:00+00:00", now_utc=now) == 1.0
    assert (
        compute_wake_sleep_seconds("2026-12-01T12:00:00+00:00", now_utc=now, min_seconds=5.0) == 5.0
    )


@pytest.mark.unit
def test_is_deadline_expired_evaluates_utc_boundary() -> None:
    t0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    t_before = datetime(2026, 12, 1, 11, 59, 59, tzinfo=UTC)
    t_after = datetime(2026, 12, 1, 12, 0, 1, tzinfo=UTC)
    assert is_deadline_expired(t0, None) is False
    assert is_deadline_expired(t_before, t0) is False
    assert is_deadline_expired(t0, t0) is True
    assert is_deadline_expired(t_after, t0) is True
