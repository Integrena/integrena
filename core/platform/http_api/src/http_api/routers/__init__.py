"""Generic Layer-1 FastAPI routers for Root-1 observability and Data Explorer."""

from __future__ import annotations

from http_api.routers import connection_records, entities, health_overview, lineage

PLATFORM_OBSERVABILITY_ROUTERS = (
    health_overview.router,
    lineage.router,
)

MODULE_EXTENSION_ROUTERS = (
    entities.router,
    connection_records.router,
)

__all__ = ["MODULE_EXTENSION_ROUTERS", "PLATFORM_OBSERVABILITY_ROUTERS"]
