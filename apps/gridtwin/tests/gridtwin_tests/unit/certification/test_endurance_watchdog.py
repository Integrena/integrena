"""Unit tests for continuous endurance watchdog drift, availability & unit formatting."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from gridtwin.certification.endurance_watchdog import (
    EnduranceCycleSnapshot,
    _current_rss_mb,
    evaluate_endurance_window,
)


@pytest.mark.unit
def test_endurance_window_passes_when_stable_above_99_9_percent() -> None:
    t0 = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 30, 0, 0, tzinfo=UTC)
    snaps = [
        EnduranceCycleSnapshot(
            cycle_index=idx,
            recorded_at_utc=t0,
            passed_checks=6,
            total_checks=6,
            rss_mb=220.0 + idx * 0.5,
            pg_active_connections=12,
            fk_orphans=0,
            readyz_ok=True,
            chaos_ran=(idx % 6 == 0),
            cycle_ms=8500.0,
        )
        for idx in range(1, 11)
    ]
    report = evaluate_endurance_window(snaps, started_at_utc=t0, finished_at_utc=t1)
    assert report.all_passed
    assert report.passed_count == 3
    md = report.to_markdown()
    assert "MB` | `<= 2048 MB`" in md
    assert "conns` | `<= 100 conns`" in md


@pytest.mark.unit
def test_endurance_window_detects_memory_leak_slope() -> None:
    t0 = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 30, 0, 0, tzinfo=UTC)
    snaps = [
        EnduranceCycleSnapshot(
            cycle_index=1,
            recorded_at_utc=t0,
            passed_checks=6,
            total_checks=6,
            rss_mb=220.0,
            pg_active_connections=10,
            fk_orphans=0,
            readyz_ok=True,
            chaos_ran=False,
            cycle_ms=8000.0,
        ),
        EnduranceCycleSnapshot(
            cycle_index=2,
            recorded_at_utc=t1,
            passed_checks=6,
            total_checks=6,
            rss_mb=420.0,
            pg_active_connections=10,
            fk_orphans=0,
            readyz_ok=True,
            chaos_ran=False,
            cycle_ms=8000.0,
        ),
    ]
    report = evaluate_endurance_window(snaps, started_at_utc=t0, finished_at_utc=t1)
    assert not report.all_passed
    mem_check = next(c for c in report.checks if c.check_id == "END-02")
    assert not mem_check.passed


@pytest.mark.unit
def test_endurance_window_fails_when_availability_drops_below_99_9_percent() -> None:
    t0 = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    snaps = [
        EnduranceCycleSnapshot(
            cycle_index=1,
            recorded_at_utc=t0,
            passed_checks=5,
            total_checks=6,
            rss_mb=210.0,
            pg_active_connections=8,
            fk_orphans=0,
            readyz_ok=True,
            chaos_ran=False,
            cycle_ms=8000.0,
        ),
    ]
    report = evaluate_endurance_window(snaps, started_at_utc=t0, finished_at_utc=t0)
    assert not report.all_passed
    avail_check = next(c for c in report.checks if c.check_id == "END-01")
    assert not avail_check.passed


@pytest.mark.unit
def test_endurance_window_fails_when_empty() -> None:
    t0 = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    empty_report = evaluate_endurance_window((), started_at_utc=t0, finished_at_utc=t0)
    assert not empty_report.all_passed


@pytest.mark.unit
def test_endurance_window_fails_on_fk_orphan_drift() -> None:
    t0 = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    snap = EnduranceCycleSnapshot(
        cycle_index=1,
        recorded_at_utc=t0,
        passed_checks=6,
        total_checks=6,
        rss_mb=200.0,
        pg_active_connections=120,
        fk_orphans=3,
        readyz_ok=True,
        chaos_ran=False,
        cycle_ms=5000.0,
    )
    assert snap.to_json_dict()["fk_orphans"] == 3
    assert _current_rss_mb() > 0.0
    orphan_report = evaluate_endurance_window((snap,), started_at_utc=t0, finished_at_utc=t0)
    assert not orphan_report.all_passed
    db_check = next(c for c in orphan_report.checks if c.check_id == "END-03")
    assert not db_check.passed
