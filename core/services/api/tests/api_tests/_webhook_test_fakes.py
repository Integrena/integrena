"""In-memory fake for WebhookEndpointRepositoryPort used by API unit tests."""

from __future__ import annotations

from dataclasses import replace

from seedwork import DomainError, Result
from webhooks import WebhookEndpoint, WebhookEndpointRepositoryPort, WebhookEventRoute


class InMemoryWebhookEndpointRepo(WebhookEndpointRepositoryPort):
    def __init__(self) -> None:
        self.endpoints: dict[str, WebhookEndpoint] = {}
        self.routes: dict[str, WebhookEventRoute] = {}

    def _hydrate(self, ep: WebhookEndpoint) -> WebhookEndpoint:
        routes = tuple(
            sorted(
                (r for r in self.routes.values() if r.endpoint_id == ep.id),
                key=lambda r: (r.priority, r.event_pattern, r.id),
            )
        )
        return replace(ep, event_routes=routes)

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        return tuple(
            self._hydrate(ep)
            for ep in self.endpoints.values()
            if bound_connection_id is None or ep.bound_connection_id == bound_connection_id
        )

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        ep = self.endpoints.get(endpoint_id)
        return None if ep is None else self._hydrate(ep)

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        slug = endpoint_slug.strip().lower()
        for ep in self.endpoints.values():
            if ep.endpoint_slug == slug:
                return self._hydrate(ep)
        return None

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        self.endpoints[endpoint.id] = endpoint
        return Result.ok(self._hydrate(endpoint))

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        removed = self.endpoints.pop(endpoint_id, None) is not None
        for rid in [k for k, v in self.routes.items() if v.endpoint_id == endpoint_id]:
            self.routes.pop(rid, None)
        return Result.ok(removed)

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        self.routes[route.id] = route
        return Result.ok(route)

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        existing = self.routes.get(route_id)
        if existing is None or existing.endpoint_id != endpoint_id:
            return Result.ok(False)
        del self.routes[route_id]
        return Result.ok(True)
