"""Modular Connection Entity Sync Temporal activities package."""

from energy.use_cases.master_data_sync.connection_sync_activities.activities import (
    MAX_SYNC_PAGES_PER_RUN,
    ConnectionEntitySyncActivities,
)

__all__ = [
    "MAX_SYNC_PAGES_PER_RUN",
    "ConnectionEntitySyncActivities",
]
