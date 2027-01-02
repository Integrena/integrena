"""Immutable platform-level trace-to-record link model for run-scoped lineage."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from seedwork import generate_id

TRACE_RECORD_LINK_ID_PREFIX = "ig_trl"


@dataclass(frozen=True, slots=True)
class TraceRecordLink:
    """Industry-agnostic association between one execution trace_id and one canonical record."""

    id: str
    trace_id: str
    entity_key: str
    record_id: str
    display_key: str
    created_at_utc: datetime
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None

    @classmethod
    def create(
        cls,
        *,
        trace_id: str,
        entity_key: str,
        record_id: str,
        display_key: str,
        created_at_utc: datetime,
        secondary_key: str | None = None,
        summary: str | None = None,
        status: str | None = None,
        delivery_status: str | None = None,
        link_id: str | None = None,
    ) -> TraceRecordLink:
        clean_trace = trace_id.strip()
        clean_entity = entity_key.strip()
        clean_record = record_id.strip()
        clean_display = display_key.strip()
        if not clean_trace:
            raise ValueError("TraceRecordLink.trace_id must be a non-empty string.")
        if not clean_entity or not clean_record:
            raise ValueError("TraceRecordLink entity_key and record_id must be non-empty strings.")
        if created_at_utc.tzinfo is None or created_at_utc.utcoffset() is None:
            raise ValueError("TraceRecordLink.created_at_utc must be timezone-aware UTC.")
        normalized_ts = created_at_utc.astimezone(UTC)
        return cls(
            id=(
                link_id.strip()
                if link_id and link_id.strip()
                else generate_id(TRACE_RECORD_LINK_ID_PREFIX)
            ),
            trace_id=clean_trace,
            entity_key=clean_entity,
            record_id=clean_record,
            display_key=clean_display or clean_record,
            secondary_key=(
                secondary_key.strip() if secondary_key and secondary_key.strip() else None
            ),
            summary=summary.strip()[:512] if summary and summary.strip() else None,
            status=status.strip()[:64] if status and status.strip() else None,
            delivery_status=(
                delivery_status.strip()[:64]
                if delivery_status and delivery_status.strip()
                else None
            ),
            created_at_utc=normalized_ts,
        )


__all__ = [
    "TRACE_RECORD_LINK_ID_PREFIX",
    "TraceRecordLink",
]
