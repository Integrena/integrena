"""Platform-owned Connection Entity Sync (pull into Hub) workflow, contracts, and activities.

Eagerly exports ONLY workflow-sandbox-pure contracts; activities and workflow class are lazily
resolved via PEP 562 ``__getattr__`` so Temporal workflow sandboxes stay 100% deterministic.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from entity_sync.connection_sync.contracts import (
    DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION,
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)

if TYPE_CHECKING:
    from entity_sync.connection_sync.activities import (
        MAX_SYNC_PAGES_PER_RUN,
        ConnectionEntitySyncActivities,
    )
    from entity_sync.connection_sync.workflow import ConnectionEntitySyncWorkflow

_LAZY_EXPORTS: dict[str, str] = {
    "ConnectionEntitySyncActivities": "entity_sync.connection_sync.activities",
    "ConnectionEntitySyncWorkflow": "entity_sync.connection_sync.workflow",
    "MAX_SYNC_PAGES_PER_RUN": "entity_sync.connection_sync.activities",
}


def __getattr__(name: str) -> object:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module 'entity_sync.connection_sync' has no attribute {name!r}")
    mod = importlib.import_module(target)
    return mod.__dict__[name]


__all__ = [
    "DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION",
    "MAX_SYNC_PAGES_PER_RUN",
    "ConnectionEntitySyncActivities",
    "ConnectionEntitySyncInput",
    "ConnectionEntitySyncOutcomeDto",
    "ConnectionEntitySyncWorkflow",
]
