"""Bounded per-tenant TTL cache with async singleflight coalescing and write-epoch coherence."""

from __future__ import annotations

import asyncio
import math
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from seedwork import utc_now

DEFAULT_METADATA_CACHE_TTL_SECONDS = 5.0
DEFAULT_METADATA_CACHE_MAX_SCOPES = 512
DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE = 512

type ScopeKey = tuple[str, str]
type TenantScopeResolver = Callable[[], tuple[str, str] | None]

_DEDICATED_SCOPE_KEY: ScopeKey = ("__dedicated__", "")


@dataclass(slots=True)
class _InFlightLoad[V]:
    """Coalesces concurrent cache misses for one ``(scope_key, key)`` without leaking tasks."""

    done: asyncio.Event = field(default_factory=asyncio.Event)
    result: tuple[V] | None = None
    error: Exception | None = None


class ScopedTtlCache[V]:
    """Bounded per-tenant TTL cache with singleflight coalescing and write-epoch coherence."""

    def __init__(
        self,
        *,
        ttl_seconds: float = DEFAULT_METADATA_CACHE_TTL_SECONDS,
        max_scopes: int = DEFAULT_METADATA_CACHE_MAX_SCOPES,
        max_entries_per_scope: int = DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE,
        tenant_scope_resolver: TenantScopeResolver | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        if isinstance(ttl_seconds, bool) or not math.isfinite(ttl_seconds) or ttl_seconds <= 0.0:
            raise ValueError("ttl_seconds must be a finite positive number")
        if (
            isinstance(max_scopes, bool)
            or isinstance(max_entries_per_scope, bool)
            or max_scopes < 1
            or max_entries_per_scope < 1
        ):
            raise ValueError("max_scopes and max_entries_per_scope must be positive integers")
        self._ttl = timedelta(seconds=ttl_seconds)
        self._max_scopes = max_scopes
        self._max_entries_per_scope = max_entries_per_scope
        self._tenant_scope_resolver = tenant_scope_resolver
        self._clock = clock
        self._write_epoch = 0
        self._buckets: OrderedDict[ScopeKey, OrderedDict[str, tuple[datetime, V]]] = OrderedDict()
        self._in_flight: dict[tuple[ScopeKey, str], _InFlightLoad[V]] = {}

    def resolve_scope_key(self) -> ScopeKey | None:
        """Return typed tuple scope key, or None to bypass cache when multi-tenant scope is unbound."""
        if self._tenant_scope_resolver is None:
            return _DEDICATED_SCOPE_KEY
        scope = self._tenant_scope_resolver()
        if scope is None:
            return None
        tenant_id = scope[0].strip()
        app_slug = scope[1].strip()
        if not tenant_id or not app_slug:
            return None
        return (tenant_id, app_slug)

    def _get_entry(self, scope_key: ScopeKey, key: str) -> tuple[V] | None:
        bucket = self._buckets.get(scope_key)
        if bucket is None:
            return None
        entry = bucket.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if self._clock() >= expires_at:
            bucket.pop(key, None)
            if not bucket:
                self._buckets.pop(scope_key, None)
            return None
        bucket.move_to_end(key)
        self._buckets.move_to_end(scope_key)
        return (value,)

    def _put(self, scope_key: ScopeKey, key: str, value: V) -> None:
        bucket = self._buckets.get(scope_key)
        if bucket is None:
            while len(self._buckets) >= self._max_scopes:
                self._buckets.popitem(last=False)
            bucket = OrderedDict()
            self._buckets[scope_key] = bucket
        else:
            self._buckets.move_to_end(scope_key)
        if key not in bucket and len(bucket) >= self._max_entries_per_scope:
            bucket.popitem(last=False)
        bucket[key] = (self._clock() + self._ttl, value)
        bucket.move_to_end(key)

    async def get_or_load(
        self,
        key: str,
        loader: Callable[[], Awaitable[V]],
        *,
        should_cache: Callable[[V], bool] | None = None,
    ) -> V:
        """Serve from cache or coalesce concurrent misses onto one backing read with epoch safety."""
        scope_key = self.resolve_scope_key()
        if scope_key is None:
            return await loader()
        flight_key = (scope_key, key)

        while True:
            hit = self._get_entry(scope_key, key)
            if hit is not None:
                return hit[0]

            existing = self._in_flight.get(flight_key)
            if existing is not None:
                await existing.done.wait()
                if existing.error is not None:
                    raise existing.error
                if existing.result is not None:
                    return existing.result[0]
                continue

            flight: _InFlightLoad[V] = _InFlightLoad()
            self._in_flight[flight_key] = flight
            epoch_before = self._write_epoch
            try:
                value = await loader()
            except Exception as exc:
                flight.error = exc
                raise
            else:
                flight.result = (value,)
                if self._write_epoch == epoch_before and (
                    should_cache is None or should_cache(value)
                ):
                    self._put(scope_key, key, value)
                return value
            finally:
                if self._in_flight.get(flight_key) is flight:
                    self._in_flight.pop(flight_key, None)
                flight.done.set()

    def invalidate_scope(self, scope_key: ScopeKey | None) -> None:
        """Invalidate cached values and detach in-flight pre-write loads for ``scope_key``."""
        self._write_epoch += 1
        if scope_key is None:
            self._buckets.clear()
            self._in_flight.clear()
            return
        self._buckets.pop(scope_key, None)
        for fk in [k for k in self._in_flight if k[0] == scope_key]:
            self._in_flight.pop(fk, None)


__all__ = [
    "DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE",
    "DEFAULT_METADATA_CACHE_MAX_SCOPES",
    "DEFAULT_METADATA_CACHE_TTL_SECONDS",
    "ScopeKey",
    "ScopedTtlCache",
    "TenantScopeResolver",
]
