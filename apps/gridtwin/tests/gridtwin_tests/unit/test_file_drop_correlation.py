"""Unit tests for FileDropPort adapters and Trace-Primary CorrelationTracker."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from gridtwin.domain import CorrelationLane
from gridtwin.systems.common import (
    CorrelationTracker,
    InMemoryFileDrop,
    LocalDirectoryFileDrop,
    ObstoreBronzeFileDrop,
    validate_relative_drop_path,
)
from storage.adapters import ObstoreObjectStorage


def test_validate_relative_drop_path_blocks_traversal_or_absolute() -> None:
    assert validate_relative_drop_path("landis_gyr/2026/batch.csv").unwrap() == (
        "landis_gyr/2026/batch.csv"
    )
    assert validate_relative_drop_path("/etc/passwd").unwrap_err().code == (
        "ABSOLUTE_DROP_PATH_FORBIDDEN"
    )
    assert validate_relative_drop_path("../escape.csv").unwrap_err().code == (
        "PATH_TRAVERSAL_BLOCKED"
    )
    assert validate_relative_drop_path("a\\b.csv").unwrap_err().code == "INVALID_DROP_PATH"


@pytest.mark.asyncio
async def test_local_directory_file_drop_writes_atomically_inside_root(tmp_path: Path) -> None:
    drop = LocalDirectoryFileDrop(tmp_path / "sftp_drop")
    payload = b"meter_serial,kwh\nLG-01,1.25\n"
    res = await drop.drop_file(
        relative_path="landis_gyr/2026/batch_001.csv",
        payload_bytes=payload,
        content_type="text/csv",
    )
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.bytes_written == len(payload)
    written_file = tmp_path / "sftp_drop" / "landis_gyr" / "2026" / "batch_001.csv"
    assert written_file.read_bytes() == payload

    blocked = await drop.drop_file(relative_path="../outside.csv", payload_bytes=b"bad")
    assert blocked.is_err


@pytest.mark.asyncio
async def test_obstore_bronze_file_drop_persists_to_object_storage() -> None:
    store = ObstoreObjectStorage.from_url("memory://gridtwin")
    drop = ObstoreBronzeFileDrop(store, prefix="tenant-a")
    res = await drop.drop_file(
        relative_path="bronze/zonos/batch.json",
        payload_bytes=b'{"ok":true}',
        content_type="application/json",
    )
    assert res.is_ok
    fetched = await store.get_bytes("tenant-a/bronze/zonos/batch.json")
    assert fetched.unwrap() == b'{"ok":true}'


@pytest.mark.asyncio
async def test_in_memory_file_drop_persists_listed_paths() -> None:
    drop = InMemoryFileDrop()
    res = await drop.drop_file(
        relative_path="itron/batch.xml",
        payload_bytes=b"<xml/>",
        content_type="application/xml",
    )
    assert res.is_ok
    assert drop.get_bytes("itron/batch.xml") == b"<xml/>"
    assert drop.list_paths() == ("itron/batch.xml",)
    drop.clear()
    assert drop.list_paths() == ()


def test_correlation_tracker_reconciles_lineage_p95_latency() -> None:
    tracker = CorrelationTracker(sla_budget_ms=5_000.0)
    t0 = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)

    for idx in range(20):
        corr_id = tracker.next_correlation_id()
        tracker.record_emitted(
            corr_id,
            component_id="hes_landis_gyr",
            lane=CorrelationLane.OUTAGE,
            recorded_at_utc=t0,
        )
        tracker.record_received(
            corr_id,
            component_id="oms_core",
            lane=CorrelationLane.OUTAGE,
            recorded_at_utc=t0 + timedelta(milliseconds=(idx + 1) * 10),
            trace_id=f"ig_trc_{idx:06d}",
            idempotency_key=f"idem-{idx}",
            is_duplicate=False,
        )

    summary = tracker.summarize()
    assert summary.emitted_count == 20
    assert summary.received_count == 20
    assert summary.correlation_chain_matched_pct == pytest.approx(100.0)
    assert summary.trace_propagation_pct == pytest.approx(100.0)
    assert summary.duplicate_side_effects == 0
    assert summary.p95_latency_ms == pytest.approx(190.0)
    assert summary.p99_latency_ms == pytest.approx(200.0)
    assert summary.sla_within_budget is True
    assert len(tracker.recent_records(limit=5)) == 5


def test_correlation_tracker_flags_duplicate_sla_breach() -> None:
    tracker = CorrelationTracker(sla_budget_ms=100.0)
    t0 = datetime(2026, 6, 15, 18, 0, tzinfo=UTC)
    corr_id = tracker.next_correlation_id()
    tracker.record_emitted(
        corr_id,
        component_id="hes_zonos",
        lane=CorrelationLane.OUTAGE,
        recorded_at_utc=t0,
    )
    tracker.record_received(
        corr_id,
        component_id="oms_core",
        lane=CorrelationLane.OUTAGE,
        recorded_at_utc=t0 + timedelta(milliseconds=250),
        trace_id=None,
        is_duplicate=True,
    )
    summary = tracker.summarize()
    assert summary.duplicate_side_effects == 1
    assert summary.trace_propagation_pct == pytest.approx(0.0)
    assert summary.sla_within_budget is False

    tracker.reset()
    reset_summary = tracker.summarize()
    assert reset_summary.emitted_count == 0
    assert reset_summary.sla_within_budget is True
