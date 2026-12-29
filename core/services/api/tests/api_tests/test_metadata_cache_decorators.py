"""Focused SRP unit tests for multi-tenant-safe singleflight metadata cache decorators."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from api.adapters.metadata_cache import (
    CachingConnectionRepository,
    CachingWebhookEndpointRepository,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    SyncMode,
)
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._connection_test_fakes import InMemoryConnectionRepo, InMemoryWebhookEndpointRepo


class _CountingWebhookRepo(InMemoryWebhookEndpointRepo):
    def __init__(self) -> None:
        super().__init__()
        self.get_by_slug_calls = 0
        self.load_started: asyncio.Event | None = None
        self.release_load: asyncio.Event | None = None

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        self.get_by_slug_calls += 1
        result = await super().get_by_slug(endpoint_slug)
        if self.load_started is not None:
            self.load_started.set()
        if self.release_load is not None:
            await self.release_load.wait()
        return result


class _CountingConnectionRepo(InMemoryConnectionRepo):
    def __init__(self) -> None:
        super().__init__()
        self.list_connections_calls = 0
        self.list_all_entities_calls = 0
        self.get_entity_by_id_calls = 0

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        self.list_connections_calls += 1
        return await super().list_connections()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        self.list_all_entities_calls += 1
        return await super().list_all_entities()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        self.get_entity_by_id_calls += 1
        return await super().get_entity_by_id(entity_id)


class _MutableClock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now = self.now + timedelta(seconds=seconds)


def _make_endpoint(
    *, endpoint_id: str = "wh_1", slug: str = "partner-webhook", name: str = "Partner Hook"
) -> WebhookEndpoint:
    return WebhookEndpoint.create(
        name=name,
        endpoint_slug=slug,
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="secret/wh",
        endpoint_id=endpoint_id,
    ).unwrap()


def _make_connection(*, conn_id: str = "conn_1", slug: str = "partner-rest") -> ConnectionSpec:
    created = ConnectionSpec.create(
        slug=slug,
        name=f"Conn {conn_id}",
        category="GENERIC",
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://partner.example.internal",
    ).unwrap()
    return replace(created, id=conn_id)


def _make_entity(*, entity_id: str = "ent_1", conn_id: str = "conn_1") -> ConnectionEntityConfig:
    created = ConnectionEntityConfig.create(
        connection_id=conn_id,
        source_entity_name="records",
        canonical_entity_type="SAMPLE_RECORD",
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    return replace(created, id=entity_id)


@pytest.mark.unit
def test_metadata_cache_rejects_invalid_ttl_or_capacity_config() -> None:
    inner = _CountingWebhookRepo()
    for bad_ttl in (0.0, -1.0, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="finite positive"):
            CachingWebhookEndpointRepository(inner, ttl_seconds=bad_ttl)
    with pytest.raises(ValueError, match="finite positive"):
        CachingWebhookEndpointRepository(inner, ttl_seconds=True)
    with pytest.raises(ValueError, match="positive integers"):
        CachingWebhookEndpointRepository(inner, max_scopes=0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_cache_coalesces_slug_reads_until_ttl_expiry() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    inner = _CountingWebhookRepo()
    ep = _make_endpoint()
    assert (await inner.save_endpoint(ep)).is_ok
    cached = CachingWebhookEndpointRepository(inner, ttl_seconds=5.0, clock=clock)

    for _ in range(10):
        found = await cached.get_by_slug("PARTNER-WEBHOOK")
        assert found is not None
        assert found.id == ep.id
    assert inner.get_by_slug_calls == 1

    # Negative lookups must NOT be cached
    assert await cached.get_by_slug("unknown-slug") is None
    assert await cached.get_by_slug("unknown-slug") is None
    assert inner.get_by_slug_calls == 3

    # Advancing past TTL forces a fresh backing read
    clock.advance(5.0)
    assert (await cached.get_by_slug("partner-webhook")) is not None
    assert inner.get_by_slug_calls == 4


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_cache_singleflight_prevents_concurrent_miss_stampede() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    inner = _CountingWebhookRepo()
    ep = _make_endpoint()
    assert (await inner.save_endpoint(ep)).is_ok
    inner.load_started = asyncio.Event()
    inner.release_load = asyncio.Event()
    cached = CachingWebhookEndpointRepository(inner, ttl_seconds=60.0, clock=clock)

    tasks = [asyncio.create_task(cached.get_by_slug("partner-webhook")) for _ in range(30)]
    await inner.load_started.wait()
    inner.release_load.set()
    results = await asyncio.gather(*tasks)

    assert all(item is not None and item.id == ep.id for item in results)
    assert inner.get_by_slug_calls == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_cache_write_during_inflight_read_never_poisons_cache() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    inner = _CountingWebhookRepo()
    ep_v1 = _make_endpoint(name="Hook V1")
    ep_v2 = replace(ep_v1, name="Hook V2")
    assert (await inner.save_endpoint(ep_v1)).is_ok
    inner.load_started = asyncio.Event()
    inner.release_load = asyncio.Event()
    cached = CachingWebhookEndpointRepository(inner, ttl_seconds=60.0, clock=clock)

    slow_read = asyncio.create_task(cached.get_by_slug("partner-webhook"))
    await inner.load_started.wait()

    # Concurrent mutation finishes BEFORE slow_read returns stale v1
    assert (await cached.save_endpoint(ep_v2)).is_ok
    inner.load_started = None
    inner.release_load.set()
    first = await slow_read
    assert first is not None and first.name == "Hook V1"

    # Next read MUST NOT see stale v1 — write epoch blocked stale cache commit
    fresh = await cached.get_by_slug("partner-webhook")
    assert fresh is not None and fresh.name == "Hook V2"
    assert inner.get_by_slug_calls == 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_cache_invalidates_immediately_on_mutations() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    inner = _CountingWebhookRepo()
    ep = _make_endpoint()
    cached = CachingWebhookEndpointRepository(inner, ttl_seconds=60.0, clock=clock)

    assert (await cached.save_endpoint(ep)).is_ok
    assert (await cached.get_by_slug("partner-webhook")) is not None
    assert inner.get_by_slug_calls == 1

    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="record.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ent_1",
        route_id="rt_1",
    ).unwrap()
    assert (await cached.save_route(route)).is_ok
    refreshed = await cached.get_by_slug("partner-webhook")
    assert refreshed is not None and len(refreshed.event_routes) == 1
    assert inner.get_by_slug_calls == 2

    assert (await cached.delete_route(endpoint_id=ep.id, route_id="rt_1")).is_ok
    after_route_del = await cached.get_by_slug("partner-webhook")
    assert after_route_del is not None and len(after_route_del.event_routes) == 0
    assert inner.get_by_slug_calls == 3

    assert (await cached.delete_endpoint(ep.id)).is_ok
    assert (await cached.get_by_slug("partner-webhook")) is None
    assert inner.get_by_slug_calls == 4


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_cache_isolates_tenants_with_fail_closed_unbound_bypass() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    active_scope: list[tuple[str, str] | None] = [("tenant:a", "sample_saas")]
    inner = _CountingWebhookRepo()
    ep_a = _make_endpoint(endpoint_id="wh_a", slug="shared-slug", name="Tenant A Hook")
    ep_b = _make_endpoint(endpoint_id="wh_b", slug="shared-slug", name="Tenant B Hook")
    cached = CachingWebhookEndpointRepository(
        inner,
        ttl_seconds=60.0,
        tenant_scope_resolver=lambda: active_scope[0],
        clock=clock,
    )

    assert (await inner.save_endpoint(ep_a)).is_ok
    got_a = await cached.get_by_slug("shared-slug")
    assert got_a is not None and got_a.id == "wh_a"
    assert inner.get_by_slug_calls == 1

    # Switch scope (including colon-delimiter collision check): MUST miss cache
    active_scope[0] = ("tenant", "a:sample_saas")
    inner.endpoints.clear()
    assert (await inner.save_endpoint(ep_b)).is_ok
    got_b = await cached.get_by_slug("shared-slug")
    assert got_b is not None and got_b.id == "wh_b"
    assert inner.get_by_slug_calls == 2

    # Unbound multi-tenant scope (None) MUST bypass cache completely (fail closed)
    active_scope[0] = None
    assert (await cached.get_by_slug("shared-slug")) is not None
    assert (await cached.get_by_slug("shared-slug")) is not None
    assert inner.get_by_slug_calls == 4


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_cache_serves_catalog_reads_with_write_invalidation() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    inner = _CountingConnectionRepo()
    conn = _make_connection()
    ent = _make_entity()
    assert (await inner.save_connection(conn)).is_ok
    assert (await inner.save_entity(ent)).is_ok
    cached = CachingConnectionRepository(inner, ttl_seconds=10.0, clock=clock)

    for _ in range(8):
        assert len(await cached.list_connections()) == 1
        assert len(await cached.list_all_entities()) == 1
        assert (await cached.get_entity_by_id(ent.id)) is not None
    assert inner.list_connections_calls == 1
    assert inner.list_all_entities_calls == 1
    assert inner.get_entity_by_id_calls == 1

    assert (
        await cached.record_entity_sync_progress(
            entity_id=ent.id,
            checkpoint_cursor="cur-9",
            records_synced_delta=12,
            synced_at_utc=clock(),
        )
    ).is_ok
    updated = await cached.get_entity_by_id(ent.id)
    assert updated is not None and updated.total_records_synced == 12
    assert len(await cached.list_all_entities()) == 1
    assert len(await cached.list_connections()) == 1
    assert inner.list_connections_calls == 2
    assert inner.list_all_entities_calls == 2
    assert inner.get_entity_by_id_calls == 2

    assert (await cached.delete_entity(ent.id)).is_ok
    assert await cached.get_entity_by_id(ent.id) is None
    assert len(await cached.list_all_entities()) == 0
    assert (await cached.delete_connection(conn.id)).is_ok
    assert len(await cached.list_connections()) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_cache_evicts_lru_entries_when_capacity_reached() -> None:
    clock = _MutableClock(datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    inner = _CountingConnectionRepo()
    for idx in range(3):
        assert (await inner.save_entity(_make_entity(entity_id=f"ent_{idx}"))).is_ok
    cached = CachingConnectionRepository(
        inner, ttl_seconds=60.0, max_entries_per_scope=2, clock=clock
    )

    assert await cached.get_entity_by_id("ent_0") is not None
    assert await cached.get_entity_by_id("ent_1") is not None
    assert inner.get_entity_by_id_calls == 2
    assert await cached.get_entity_by_id("ent_2") is not None
    assert inner.get_entity_by_id_calls == 3
    assert await cached.get_entity_by_id("ent_1") is not None
    assert inner.get_entity_by_id_calls == 3
    assert await cached.get_entity_by_id("ent_0") is not None
    assert inner.get_entity_by_id_calls == 4
