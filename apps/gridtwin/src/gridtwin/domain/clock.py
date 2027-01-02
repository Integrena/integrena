"""Deterministic SimulationClock supporting Live, Accelerated, Frozen/Step, and Backfill modes."""

from __future__ import annotations

import math
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

_DEFAULT_EPOCH_UTC = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
MAX_SPEED_MULTIPLIER = 10_000.0
MAX_ADVANCE_SECONDS = 3_155_760_000.0  # 100 years


def _validate_speed(speed_multiplier: float) -> float:
    if (
        isinstance(speed_multiplier, bool)
        or not math.isfinite(speed_multiplier)
        or not (0.0 < speed_multiplier <= MAX_SPEED_MULTIPLIER)
    ):
        raise ValueError(
            f"speed_multiplier must be finite in (0, {MAX_SPEED_MULTIPLIER}], got {speed_multiplier!r}"
        )
    return float(speed_multiplier)


class ClockMode(StrEnum):
    """Operating mode for GridTwin's deterministic simulation clock."""

    LIVE_REALTIME = "LIVE_REALTIME"
    LIVE_ACCELERATED = "LIVE_ACCELERATED"
    FROZEN = "FROZEN"
    BACKFILL = "BACKFILL"


@dataclass(frozen=True)
class ClockSnapshot:
    """Immutable view of SimulationClock state for API/UI telemetry."""

    mode: ClockMode
    current_utc: datetime
    speed_multiplier: float


class SimulationClock:
    """Thread-safe injectable clock for deterministic Live, Accelerated, Step, and Backfill runs."""

    def __init__(
        self,
        *,
        mode: ClockMode = ClockMode.FROZEN,
        initial_utc: datetime | None = None,
        speed_multiplier: float = 1.0,
        wall_clock: Callable[[], datetime] | None = None,
    ) -> None:
        if initial_utc is not None and (
            initial_utc.tzinfo is None or initial_utc.utcoffset() is None
        ):
            raise ValueError("initial_utc must be timezone-aware UTC")
        validated_speed = _validate_speed(speed_multiplier)
        self._lock = threading.RLock()
        self._wall_clock: Callable[[], datetime] = wall_clock or (lambda: datetime.now(UTC))
        self._mode = mode
        wall_now = self._wall_clock().astimezone(UTC)
        if initial_utc is not None:
            self._anchor_sim_utc = initial_utc.astimezone(UTC)
        elif mode is ClockMode.LIVE_REALTIME:
            self._anchor_sim_utc = wall_now
        else:
            self._anchor_sim_utc = _DEFAULT_EPOCH_UTC
        self._anchor_wall_utc = wall_now
        self._speed = validated_speed

    def now(self) -> datetime:
        """Return the current timezone-aware UTC simulation timestamp."""
        with self._lock:
            if self._mode in (ClockMode.FROZEN, ClockMode.BACKFILL):
                return self._anchor_sim_utc
            elapsed = (self._wall_clock().astimezone(UTC) - self._anchor_wall_utc).total_seconds()
            factor = 1.0 if self._mode is ClockMode.LIVE_REALTIME else self._speed
            return self._anchor_sim_utc + timedelta(seconds=elapsed * factor)

    def __call__(self) -> datetime:
        return self.now()

    def snapshot(self) -> ClockSnapshot:
        """Return an immutable snapshot of current mode, timestamp, and speed."""
        with self._lock:
            return ClockSnapshot(
                mode=self._mode,
                current_utc=self.now(),
                speed_multiplier=self._speed,
            )

    def configure(
        self,
        *,
        mode: ClockMode | None = None,
        speed_multiplier: float | None = None,
        set_time_utc: datetime | None = None,
    ) -> ClockSnapshot:
        """Atomically update clock mode, speed, or current simulated timestamp."""
        validated_speed = (
            _validate_speed(speed_multiplier) if speed_multiplier is not None else None
        )
        if set_time_utc is not None and (
            set_time_utc.tzinfo is None or set_time_utc.utcoffset() is None
        ):
            raise ValueError("set_time_utc must be timezone-aware UTC")
        with self._lock:
            current = set_time_utc.astimezone(UTC) if set_time_utc is not None else self.now()
            self._anchor_sim_utc = current
            self._anchor_wall_utc = self._wall_clock().astimezone(UTC)
            if mode is not None:
                self._mode = mode
            if validated_speed is not None:
                self._speed = validated_speed
            return ClockSnapshot(
                mode=self._mode,
                current_utc=self._anchor_sim_utc,
                speed_multiplier=self._speed,
            )

    def advance(self, delta: timedelta) -> datetime:
        """Deterministically advance the simulation clock by ``delta``."""
        seconds = delta.total_seconds()
        if seconds < 0.0 or seconds > MAX_ADVANCE_SECONDS:
            raise ValueError(f"delta must be between 0 and {int(MAX_ADVANCE_SECONDS)} seconds")
        with self._lock:
            current = self.now() + delta
            self._anchor_sim_utc = current
            self._anchor_wall_utc = self._wall_clock().astimezone(UTC)
            return current


__all__ = [
    "MAX_ADVANCE_SECONDS",
    "MAX_SPEED_MULTIPLIER",
    "ClockMode",
    "ClockSnapshot",
    "SimulationClock",
]
