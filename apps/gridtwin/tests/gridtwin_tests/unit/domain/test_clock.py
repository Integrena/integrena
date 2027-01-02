"""Unit tests for GridTwin deterministic SimulationClock."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from gridtwin.domain.clock import ClockMode, SimulationClock


@pytest.mark.unit
def test_simulation_clock_frozen_mode_advances_deterministically() -> None:
    epoch = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    clock = SimulationClock(mode=ClockMode.FROZEN, initial_utc=epoch)
    assert clock() == epoch
    assert clock.advance(timedelta(minutes=15)) == datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    snap = clock.snapshot()
    assert snap.mode is ClockMode.FROZEN
    assert snap.current_utc == datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    assert snap.speed_multiplier == 1.0


@pytest.mark.unit
def test_simulation_clock_accelerated_mode_scales_elapsed_wall_time() -> None:
    wall = [datetime(2026, 6, 1, 0, 0, tzinfo=UTC)]
    clock = SimulationClock(
        mode=ClockMode.LIVE_ACCELERATED,
        initial_utc=wall[0],
        speed_multiplier=60.0,
        wall_clock=lambda: wall[0],
    )
    wall[0] = wall[0] + timedelta(seconds=10)
    assert clock.now() == datetime(2026, 6, 1, 0, 10, tzinfo=UTC)

    updated = clock.configure(
        mode=ClockMode.LIVE_REALTIME,
        speed_multiplier=1.0,
        set_time_utc=datetime(2026, 7, 1, 0, 0, tzinfo=UTC),
    )
    assert updated.mode is ClockMode.LIVE_REALTIME
    wall[0] = wall[0] + timedelta(seconds=30)
    assert clock.now() == datetime(2026, 7, 1, 0, 0, 30, tzinfo=UTC)


@pytest.mark.unit
def test_simulation_clock_rejects_invalid_inputs() -> None:
    naive = datetime(2026, 6, 1, 0, 0)
    with pytest.raises(ValueError, match="timezone-aware"):
        SimulationClock(initial_utc=naive)
    with pytest.raises(ValueError, match="speed_multiplier"):
        SimulationClock(speed_multiplier=0.0)
    with pytest.raises(ValueError, match="speed_multiplier"):
        SimulationClock(speed_multiplier=float("nan"))
    with pytest.raises(ValueError, match="speed_multiplier"):
        SimulationClock(speed_multiplier=float("inf"))
    clock = SimulationClock()
    with pytest.raises(ValueError, match="delta"):
        clock.advance(timedelta(seconds=-1))
    with pytest.raises(ValueError, match="speed_multiplier"):
        clock.configure(speed_multiplier=-2.0)
    with pytest.raises(ValueError, match="speed_multiplier"):
        clock.configure(speed_multiplier=float("nan"))
    with pytest.raises(ValueError, match="timezone-aware"):
        clock.configure(set_time_utc=naive)
