"""Layer-1 FastAPI router registry for the Pure HTTP Operations Cockpit API."""

from api.routers import (
    audit_log,
    calendar,
    connections,
    deliveries,
    health,
    notifications,
    pipelines,
    policies,
    replay,
    webhooks,
    workflows,
)
from api.routers.entity_sync import ENTITY_SYNC_ROUTERS

ALL_ROUTERS = (
    health.router,
    pipelines.router,
    replay.router,
    deliveries.router,
    policies.router,
    calendar.router,
    connections.router,
    webhooks.router,
    workflows.router,
    notifications.router,
    audit_log.router,
    *ENTITY_SYNC_ROUTERS,
)

__all__ = ["ALL_ROUTERS"]
