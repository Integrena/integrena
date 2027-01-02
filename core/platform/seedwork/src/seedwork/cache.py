"""Pure deterministic-clock in-process TTL cache for reference-data snapshots."""

from __future__ import annotations

import math
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from seedwork.validation import utc_now


class TtlCache[T]:
    """Single-snapshot in-process TTL cache driven by an injectable UTC clock.

    Designed for read-heavy reference catalogs (e.g., code tables, policy snapshots) where
    local writes invalidate immediately and peer replicas converge within ``ttl_seconds``.
    """

    def __init__(
        self,
        *,
        ttl_seconds: float = 60.0,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        if isinstance(ttl_seconds, bool) or not math.isfinite(ttl_seconds) or ttl_seconds <= 0.0:
            raise ValueError("TtlCache.ttl_seconds must be a finite number > 0.")
        self._ttl = timedelta(seconds=ttl_seconds)
        self._clock = clock
        self._has_value = False
        self._value: T | None = None
        self._expires_at_utc: datetime | None = None

    @property
    def ttl_seconds(self) -> float:
        return self._ttl.total_seconds()

    @property
    def expires_at_utc(self) -> datetime | None:
        return self._expires_at_utc

    def get(self) -> T | None:
        """Return cached snapshot if present and unexpired, else ``None``."""
        if not self._has_value or self._expires_at_utc is None:
            return None
        now = self._clock().astimezone(UTC)
        if now >= self._expires_at_utc:
            self.invalidate()
            return None
        return self._value

    def set(self, value: T) -> T:
        """Store a new snapshot with expiry ``clock() + ttl_seconds``."""
        now = self._clock().astimezone(UTC)
        self._value = value
        self._has_value = True
        self._expires_at_utc = now + self._ttl
        return value

    def invalidate(self) -> None:
        """Immediately evict the cached snapshot."""
        self._has_value = False
        self._value = None
        self._expires_at_utc = None


__all__ = ["TtlCache"]
