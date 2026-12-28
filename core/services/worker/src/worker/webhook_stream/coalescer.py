"""Deterministic in-memory micro-batch coalescing and key-ordered sorting for DATA webhooks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType

from seedwork import JsonDict

_UNIVERSAL_NATURAL_KEY_FIELDS: tuple[str, ...] = (
    "external_id",
    "id",
    "account_number",
    "record_id",
    "serial_number",
    "code",
    "key",
    "order_id",
    "external_order_id",
)

_TIMESTAMP_CANDIDATE_FIELDS: tuple[str, ...] = (
    "updated_at_utc",
    "updated_at",
    "modified_at_utc",
    "modified_at",
    "timestamp_utc",
    "timestamp",
    "event_time_utc",
    "event_time",
    "created_at_utc",
)


@dataclass(frozen=True, slots=True)
class CoalescedRecordItem:
    """One extracted webhook record tagged with its originating Kafka frame and ordering keys."""

    ack_token: str
    raw_event_id: str
    trace_id: str
    correlation_id: str
    record: JsonDict
    natural_key: str | None
    updated_at_epoch: float
    sequence_no: int


@dataclass(frozen=True, slots=True)
class CoalesceResult:
    """Deterministically sorted winners plus ordered superseded fallbacks per natural key."""

    winners: tuple[CoalescedRecordItem, ...]
    superseded_count: int = 0
    fallbacks_by_key: Mapping[str, tuple[CoalescedRecordItem, ...]] = field(
        default_factory=lambda: MappingProxyType({})
    )


def _clean_key_value(raw: object) -> str | None:
    if isinstance(raw, str):
        cleaned = raw.strip()
        return cleaned if cleaned else None
    if isinstance(raw, int) and not isinstance(raw, bool):
        return str(raw)
    return None


def extract_natural_key(record: JsonDict) -> str | None:
    """Extract a deterministic domain-agnostic natural key from a JSON record payload."""
    for field_name in _UNIVERSAL_NATURAL_KEY_FIELDS:
        val = _clean_key_value(record.get(field_name))
        if val is not None:
            return val
    # Generic suffix scan supports any solution's natural key (e.g., external_*_id, *_serial_number, *_code)
    # without leaking any vertical domain nouns into core/services/worker.
    for key in sorted(record):
        low = key.strip().lower()
        if (
            (low.startswith("external_") and low.endswith("_id"))
            or low.endswith("_serial_number")
            or low.endswith("_code")
        ):
            val = _clean_key_value(record.get(key))
            if val is not None:
                return val
    return None


def extract_record_timestamp_epoch(record: JsonDict, *, fallback_utc: datetime) -> float:
    """Extract an ISO-8601 or epoch update timestamp from a record, falling back to receipt time."""
    for field_name in _TIMESTAMP_CANDIDATE_FIELDS:
        raw = record.get(field_name)
        if isinstance(raw, int | float) and not isinstance(raw, bool):
            return float(raw)
        if isinstance(raw, str) and raw.strip():
            text = raw.strip()
            if text.endswith("Z"):
                text = f"{text[:-1]}+00:00"
            try:
                parsed = datetime.fromisoformat(text)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=UTC)
                return parsed.astimezone(UTC).timestamp()
            except ValueError:
                continue
    return fallback_utc.astimezone(UTC).timestamp()


def coalesce_and_sort_records(items: Sequence[CoalescedRecordItem]) -> CoalesceResult:
    """Collapse duplicate natural keys by latest (updated_at_epoch, sequence_no) and sort deterministically.

    Prevents PostgreSQL ``CardinalityViolationError`` (P-03) when multiple updates to the same
    record arrive inside one micro-batch (K-05) and eliminates ``40P01`` deadlocks (P-02) by
    acquiring row locks in a consistent ascending natural-key order across concurrent workers.
    """
    grouped_by_key: dict[str, list[CoalescedRecordItem]] = {}
    unkeyed: list[CoalescedRecordItem] = []

    for item in items:
        if item.natural_key is None:
            unkeyed.append(item)
            continue
        grouped_by_key.setdefault(item.natural_key, []).append(item)

    winners: list[CoalescedRecordItem] = []
    fallbacks: dict[str, tuple[CoalescedRecordItem, ...]] = {}
    superseded_count = 0
    for key in sorted(grouped_by_key):
        ranked = sorted(
            grouped_by_key[key],
            key=lambda item: (item.updated_at_epoch, item.sequence_no),
            reverse=True,
        )
        winners.append(ranked[0])
        if len(ranked) > 1:
            superseded_count += len(ranked) - 1
            fallbacks[key] = tuple(ranked[1:])

    sorted_unkeyed = sorted(unkeyed, key=lambda item: item.sequence_no)
    return CoalesceResult(
        winners=(*winners, *sorted_unkeyed),
        superseded_count=superseded_count,
        fallbacks_by_key=MappingProxyType(fallbacks),
    )


__all__ = [
    "CoalesceResult",
    "CoalescedRecordItem",
    "coalesce_and_sort_records",
    "extract_natural_key",
    "extract_record_timestamp_epoch",
]
