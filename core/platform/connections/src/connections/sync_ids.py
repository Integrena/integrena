"""Canonical Temporal workflow and schedule identifier builders for Connection Entity Syncs."""

from __future__ import annotations

SYNC_WORKFLOW_ID_PREFIX = "sync:"
SYNC_SCHEDULE_ID_PREFIX = "sync-sched-"
CONNECTION_SYNC_TAG = "sync"


def schedule_id_for(connection_id: str, entity_id: str) -> str:
    """Return the canonical Temporal schedule ID for a (connection, entity) pair."""
    return f"{SYNC_SCHEDULE_ID_PREFIX}{connection_id}-{entity_id}"


def sync_workflow_id_prefix_for(connection_id: str, entity_id: str) -> str:
    """Return the common Temporal workflow ID prefix shared by scheduled (-) and manual (:) runs."""
    return f"{SYNC_WORKFLOW_ID_PREFIX}{connection_id}:{entity_id}"


__all__ = [
    "CONNECTION_SYNC_TAG",
    "SYNC_SCHEDULE_ID_PREFIX",
    "SYNC_WORKFLOW_ID_PREFIX",
    "schedule_id_for",
    "sync_workflow_id_prefix_for",
]
