"""Unit tests for platform TraceRecordLink domain invariants."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from strace import TRACE_RECORD_LINK_ID_PREFIX, TraceRecordLink


@pytest.mark.unit
def test_trace_record_link_create_normalizes_fields() -> None:
    ts = datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC)
    link = TraceRecordLink.create(
        trace_id="  ig_trc_abc123  ",
        entity_key="  consumers  ",
        record_id="  ig_cns_001  ",
        display_key="  ACCT-0001  ",
        secondary_key="  RESIDENTIAL  ",
        summary="  Utility Customer 1  ",
        status="  ACTIVE  ",
        created_at_utc=ts,
    )
    assert link.id.startswith(f"{TRACE_RECORD_LINK_ID_PREFIX}_")
    assert link.trace_id == "ig_trc_abc123"
    assert link.entity_key == "consumers"
    assert link.record_id == "ig_cns_001"
    assert link.display_key == "ACCT-0001"
    assert link.secondary_key == "RESIDENTIAL"
    assert link.summary == "Utility Customer 1"
    assert link.status == "ACTIVE"
    assert link.created_at_utc == ts


@pytest.mark.unit
def test_trace_record_link_rejects_empty_trace_id() -> None:
    with pytest.raises(ValueError, match="trace_id"):
        TraceRecordLink.create(
            trace_id="   ",
            entity_key="consumers",
            record_id="ig_cns_001",
            display_key="ACCT-0001",
            created_at_utc=datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC),
        )


@pytest.mark.unit
def test_trace_record_link_rejects_empty_entity_key() -> None:
    with pytest.raises(ValueError, match="entity_key"):
        TraceRecordLink.create(
            trace_id="ig_trc_abc123",
            entity_key="",
            record_id="ig_cns_001",
            display_key="ACCT-0001",
            created_at_utc=datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC),
        )


@pytest.mark.unit
def test_trace_record_link_rejects_naive_timestamp() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        TraceRecordLink.create(
            trace_id="ig_trc_abc123",
            entity_key="consumers",
            record_id="ig_cns_001",
            display_key="ACCT-0001",
            created_at_utc=datetime(2026, 12, 27, 14, 0, 0),
        )
