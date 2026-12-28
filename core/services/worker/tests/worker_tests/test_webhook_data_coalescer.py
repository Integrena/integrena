"""Unit tests for micro-batch webhook coalescer (K-05 duplicate collapse, P-02 sort, P-03 dedup)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from seedwork import JsonDict
from worker.webhook_stream import (
    CoalescedRecordItem,
    coalesce_and_sort_records,
    extract_natural_key,
    extract_record_timestamp_epoch,
)

_BASE = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
def test_coalescer_collapses_duplicate_keys_by_latest_timestamp_k05_p03() -> None:
    items: list[CoalescedRecordItem] = []
    for idx in range(50):
        ts = _BASE + timedelta(seconds=idx)
        rec: JsonDict = {"external_id": "REC-HOT", "version": idx, "updated_at_utc": ts.isoformat()}
        items.append(
            CoalescedRecordItem(
                ack_token=f"tok-{idx}",
                raw_event_id=f"raw-{idx}",
                trace_id=f"trc-{idx}",
                correlation_id=f"corr-{idx}",
                record=rec,
                natural_key=extract_natural_key(rec),
                updated_at_epoch=extract_record_timestamp_epoch(rec, fallback_utc=_BASE),
                sequence_no=idx,
            )
        )
    # Append an out-of-order stale update after the newest one: newer timestamp must still win.
    stale_rec: JsonDict = {
        "external_id": "REC-HOT",
        "version": 5,
        "updated_at_utc": (_BASE + timedelta(seconds=5)).isoformat(),
    }
    items.append(
        CoalescedRecordItem(
            ack_token="tok-stale",
            raw_event_id="raw-stale",
            trace_id="trc-stale",
            correlation_id="corr-stale",
            record=stale_rec,
            natural_key=extract_natural_key(stale_rec),
            updated_at_epoch=extract_record_timestamp_epoch(stale_rec, fallback_utc=_BASE),
            sequence_no=51,
        )
    )

    result = coalesce_and_sort_records(items)
    assert len(result.winners) == 1
    assert result.superseded_count == 50
    assert result.winners[0].record["version"] == 49


@pytest.mark.unit
def test_coalescer_sorts_deterministically_for_deadlock_prevention_p02() -> None:
    keys = ("KEY-Z", "KEY-A", "KEY-M", "KEY-B")
    items = [
        CoalescedRecordItem(
            ack_token=f"tok-{i}",
            raw_event_id=f"raw-{i}",
            trace_id=f"trc-{i}",
            correlation_id=f"corr-{i}",
            record={"external_id": key},
            natural_key=key,
            updated_at_epoch=_BASE.timestamp(),
            sequence_no=i,
        )
        for i, key in enumerate(keys)
    ]
    result = coalesce_and_sort_records(items)
    assert [item.natural_key for item in result.winners] == ["KEY-A", "KEY-B", "KEY-M", "KEY-Z"]


@pytest.mark.unit
def test_coalescer_preserves_unkeyed_records_with_generic_suffix_keys() -> None:
    assert extract_natural_key({"external_widget_id": "W-7"}) == "W-7"
    assert extract_natural_key({"asset_serial_number": "SN-99"}) == "SN-99"
    assert extract_natural_key({"region_code": "R-4"}) == "R-4"
    assert extract_natural_key({"payload_only": "hello"}) is None

    items = [
        CoalescedRecordItem(
            ack_token="t1",
            raw_event_id="r1",
            trace_id="tr1",
            correlation_id="c1",
            record={"payload_only": "a"},
            natural_key=None,
            updated_at_epoch=_BASE.timestamp(),
            sequence_no=1,
        ),
        CoalescedRecordItem(
            ack_token="t2",
            raw_event_id="r2",
            trace_id="tr2",
            correlation_id="c2",
            record={"payload_only": "b"},
            natural_key=None,
            updated_at_epoch=_BASE.timestamp(),
            sequence_no=2,
        ),
    ]
    result = coalesce_and_sort_records(items)
    assert len(result.winners) == 2
    assert result.superseded_count == 0
