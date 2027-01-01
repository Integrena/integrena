"""Pure stdlib bulk command chunk grouping, egress queue routing, and deadline helpers."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

UNBOUND_TARGET_BUCKET = "__unbound__"
DEFAULT_TASK_QUEUE = "default"
EGRESS_QUEUE_PREFIX = "egress."


@dataclass(frozen=True, slots=True)
class VendorItemGroup:
    """Deterministic vendor-scoped group of command item IDs for isolated egress dispatch."""

    vendor: str
    item_ids: tuple[str, ...]


def group_items_by_vendor[ItemT](
    items: Sequence[ItemT],
    *,
    id_fn: Callable[[ItemT], str],
    vendor_fn: Callable[[ItemT], str | None],
    unbound_bucket: str = UNBOUND_TARGET_BUCKET,
) -> tuple[VendorItemGroup, ...]:
    """Partition due command items into deterministically sorted vendor buckets."""
    grouped: dict[str, list[str]] = defaultdict(list)
    for item in items:
        raw_vendor = vendor_fn(item)
        key = raw_vendor.strip().lower() if raw_vendor and raw_vendor.strip() else unbound_bucket
        grouped[key].append(id_fn(item))
    return tuple(
        VendorItemGroup(vendor=vendor, item_ids=tuple(ids))
        for vendor, ids in sorted(grouped.items())
    )


def resolve_egress_queue(
    vendor: str,
    *,
    default_queue: str = DEFAULT_TASK_QUEUE,
    egress_prefix: str = EGRESS_QUEUE_PREFIX,
    unbound_bucket: str = UNBOUND_TARGET_BUCKET,
) -> str:
    """Map a target vendor key to its rate-isolated egress queue (or default when unbound)."""
    clean = vendor.strip().lower()
    if not clean or clean == unbound_bucket:
        return default_queue
    return f"{egress_prefix}{clean}"


def compute_wake_sleep_seconds(
    next_wake_iso_utc: str,
    *,
    now_utc: datetime,
    min_seconds: float = 1.0,
) -> float:
    """Compute a lower-bounded sleep interval in seconds until ``next_wake_iso_utc``."""
    wake_at = datetime.fromisoformat(next_wake_iso_utc).astimezone(UTC)
    current = now_utc.astimezone(UTC)
    return max(min_seconds, (wake_at - current).total_seconds())


def is_deadline_expired(now_utc: datetime, deadline_utc: datetime | None) -> bool:
    """Return True iff a hard deadline is set and ``now_utc`` has reached or passed it."""
    if deadline_utc is None:
        return False
    return now_utc.astimezone(UTC) >= deadline_utc.astimezone(UTC)


__all__ = [
    "DEFAULT_TASK_QUEUE",
    "EGRESS_QUEUE_PREFIX",
    "UNBOUND_TARGET_BUCKET",
    "VendorItemGroup",
    "compute_wake_sleep_seconds",
    "group_items_by_vendor",
    "is_deadline_expired",
    "resolve_egress_queue",
]
