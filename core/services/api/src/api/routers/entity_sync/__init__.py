"""Layer-1 FastAPI routers for generic GEM Explorer and Entity Sync Route CRUD."""

from api.routers.entity_sync import gem_routes, route_routes

ENTITY_SYNC_ROUTERS = (
    gem_routes.router,
    route_routes.router,
)

__all__ = ["ENTITY_SYNC_ROUTERS"]
