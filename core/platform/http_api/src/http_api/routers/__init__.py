"""Generic Layer-1 FastAPI routers backed by ApiModuleExtensions vertical providers."""

from __future__ import annotations

from http_api.routers import connection_records, entities, health_overview, lineage

MODULE_EXTENSION_ROUTERS = (
    health_overview.router,
    lineage.router,
    entities.router,
    connection_records.router,
)

__all__ = ["MODULE_EXTENSION_ROUTERS"]
