"""Multi-tenant-safe singleflight TTL repository cache decorators for hot API paths."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from api.adapters._scoped_ttl_cache import (
    DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE,
    DEFAULT_METADATA_CACHE_MAX_SCOPES,
    DEFAULT_METADATA_CACHE_TTL_SECONDS,
    ScopedTtlCache,
    ScopeKey,
    TenantScopeResolver,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from seedwork import DomainError, Result, utc_now
from webhooks import (
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)

_ALL_CONNECTIONS_KEY = "__connections__"
_ALL_ENTITIES_KEY = "__all_entities__"


class CachingWebhookEndpointRepository(WebhookEndpointRepositoryPort):
    """Short-TTL write-invalidated singleflight cache decorator for ``get_by_slug`` lookups."""

    def __init__(
        self,
        inner: WebhookEndpointRepositoryPort,
        *,
        ttl_seconds: float = DEFAULT_METADATA_CACHE_TTL_SECONDS,
        max_scopes: int = DEFAULT_METADATA_CACHE_MAX_SCOPES,
        max_entries_per_scope: int = DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE,
        tenant_scope_resolver: TenantScopeResolver | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._inner = inner
        self._slug_cache: ScopedTtlCache[WebhookEndpoint | None] = ScopedTtlCache(
            ttl_seconds=ttl_seconds,
            max_scopes=max_scopes,
            max_entries_per_scope=max_entries_per_scope,
            tenant_scope_resolver=tenant_scope_resolver,
            clock=clock,
        )

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        return await self._inner.list_endpoints(bound_connection_id=bound_connection_id)

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        return await self._inner.get_by_id(endpoint_id)

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        norm_slug = endpoint_slug.strip().lower()
        return await self._slug_cache.get_or_load(
            norm_slug,
            lambda: self._inner.get_by_slug(endpoint_slug),
            should_cache=lambda ep: ep is not None,
        )

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        try:
            return await self._inner.save_endpoint(endpoint)
        finally:
            self._slug_cache.invalidate_scope(self._slug_cache.resolve_scope_key())

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        try:
            return await self._inner.delete_endpoint(endpoint_id)
        finally:
            self._slug_cache.invalidate_scope(self._slug_cache.resolve_scope_key())

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        try:
            return await self._inner.save_route(route)
        finally:
            self._slug_cache.invalidate_scope(self._slug_cache.resolve_scope_key())

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        try:
            return await self._inner.delete_route(endpoint_id=endpoint_id, route_id=route_id)
        finally:
            self._slug_cache.invalidate_scope(self._slug_cache.resolve_scope_key())


class CachingConnectionRepository(ConnectionRepositoryPort):
    """Short-TTL write-invalidated singleflight cache decorator for catalog & webhook lookups."""

    def __init__(
        self,
        inner: ConnectionRepositoryPort,
        *,
        ttl_seconds: float = DEFAULT_METADATA_CACHE_TTL_SECONDS,
        max_scopes: int = DEFAULT_METADATA_CACHE_MAX_SCOPES,
        max_entries_per_scope: int = DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE,
        tenant_scope_resolver: TenantScopeResolver | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._inner = inner
        self._connections_cache: ScopedTtlCache[tuple[ConnectionSpec, ...]] = ScopedTtlCache(
            ttl_seconds=ttl_seconds,
            max_scopes=max_scopes,
            max_entries_per_scope=2,
            tenant_scope_resolver=tenant_scope_resolver,
            clock=clock,
        )
        self._entities_list_cache: ScopedTtlCache[tuple[ConnectionEntityConfig, ...]] = (
            ScopedTtlCache(
                ttl_seconds=ttl_seconds,
                max_scopes=max_scopes,
                max_entries_per_scope=2,
                tenant_scope_resolver=tenant_scope_resolver,
                clock=clock,
            )
        )
        self._entity_by_id_cache: ScopedTtlCache[ConnectionEntityConfig | None] = ScopedTtlCache(
            ttl_seconds=ttl_seconds,
            max_scopes=max_scopes,
            max_entries_per_scope=max_entries_per_scope,
            tenant_scope_resolver=tenant_scope_resolver,
            clock=clock,
        )

    def _invalidate_current_scope(self) -> None:
        scope_key = self._connections_cache.resolve_scope_key()
        self._connections_cache.invalidate_scope(scope_key)
        self._entities_list_cache.invalidate_scope(scope_key)
        self._entity_by_id_cache.invalidate_scope(scope_key)

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return await self._connections_cache.get_or_load(
            _ALL_CONNECTIONS_KEY,
            self._inner.list_connections,
        )

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return await self._inner.get_by_id(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return await self._inner.get_by_slug(slug)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        try:
            return await self._inner.save_connection(spec)
        finally:
            self._invalidate_current_scope()

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        try:
            return await self._inner.delete_connection(connection_id)
        finally:
            self._invalidate_current_scope()

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return await self._inner.list_entities(connection_id)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return await self._entities_list_cache.get_or_load(
            _ALL_ENTITIES_KEY,
            self._inner.list_all_entities,
        )

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return await self._entity_by_id_cache.get_or_load(
            entity_id,
            lambda: self._inner.get_entity_by_id(entity_id),
            should_cache=lambda ent: ent is not None,
        )

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        try:
            return await self._inner.save_entity(entity)
        finally:
            self._invalidate_current_scope()

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        try:
            return await self._inner.record_entity_sync_progress(
                entity_id=entity_id,
                checkpoint_cursor=checkpoint_cursor,
                records_synced_delta=records_synced_delta,
                synced_at_utc=synced_at_utc,
            )
        finally:
            self._invalidate_current_scope()

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        try:
            return await self._inner.delete_entity(entity_id)
        finally:
            self._invalidate_current_scope()


__all__ = [
    "DEFAULT_METADATA_CACHE_MAX_ENTRIES_PER_SCOPE",
    "DEFAULT_METADATA_CACHE_MAX_SCOPES",
    "DEFAULT_METADATA_CACHE_TTL_SECONDS",
    "CachingConnectionRepository",
    "CachingWebhookEndpointRepository",
    "ScopeKey",
    "TenantScopeResolver",
]
