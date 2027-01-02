"""Pure unit tests for seedwork.cache.TtlCache."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from seedwork import TtlCache


def test_ttl_cache_returns_stored_value_before_expiry() -> None:
    now = datetime(2026, 11, 1, 10, 0, 0, tzinfo=UTC)
    cache: TtlCache[dict[str, int]] = TtlCache(ttl_seconds=60.0, clock=lambda: now)
    assert cache.get() is None

    cache.set({"a": 1})
    assert cache.get() == {"a": 1}
    assert cache.expires_at_utc == now + timedelta(seconds=60)


def test_ttl_cache_evicts_value_at_exact_expiry_boundary() -> None:
    current = [datetime(2026, 11, 1, 10, 0, 0, tzinfo=UTC)]
    cache: TtlCache[str] = TtlCache(ttl_seconds=30.0, clock=lambda: current[0])
    cache.set("snapshot-v1")

    current[0] = current[0] + timedelta(seconds=29, milliseconds=999)
    assert cache.get() == "snapshot-v1"

    current[0] = datetime(2026, 11, 1, 10, 0, 30, tzinfo=UTC)
    assert cache.get() is None
    assert cache.expires_at_utc is None


def test_ttl_cache_invalidate_evicts_immediately() -> None:
    now = datetime(2026, 11, 1, 10, 0, 0, tzinfo=UTC)
    cache: TtlCache[str] = TtlCache(ttl_seconds=60.0, clock=lambda: now)
    cache.set("snapshot-v1")
    cache.invalidate()
    assert cache.get() is None


def test_ttl_cache_rejects_non_positive_ttl() -> None:
    with pytest.raises(ValueError, match="ttl_seconds"):
        TtlCache(ttl_seconds=0.0)
    with pytest.raises(ValueError, match="ttl_seconds"):
        TtlCache(ttl_seconds=-5.0)
