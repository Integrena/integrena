"""Async context manager supervising the background ``WorkflowIndexSyncer`` task."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator

from temporalio.client import Client

from config import RuntimeSettings, TenancyMode
from database import SessionProviderPort
from temporal.index import (
    DatabaseProviderWorkflowIndexRepository,
    TemporalClientWorkflowIndexSource,
    WorkflowIndexSyncer,
)
from worker._identity import unique_runtime_identity
from worker.cli import WorkerCliOptions, WorkerTierOption


def should_run_workflow_index_syncer(
    *,
    settings: RuntimeSettings,
    options: WorkerCliOptions,
) -> bool:
    """Run the CQRS Visibility syncer only on dedicated DEFAULT/ALL workers (never egress)."""
    return (
        options.egress_slug is None
        and options.tier in (WorkerTierOption.DEFAULT, WorkerTierOption.ALL)
        and settings.tenancy_mode is TenancyMode.DEDICATED
    )


@contextlib.asynccontextmanager
async def workflow_index_syncer_lifespan(
    *,
    client: Client,
    db_provider: SessionProviderPort,
    settings: RuntimeSettings,
    options: WorkerCliOptions,
    role_name: str,
    shutdown_event: asyncio.Event,
) -> AsyncIterator[None]:
    """Start ``WorkflowIndexSyncer`` for dedicated workers and cancel cleanly on teardown."""
    if not should_run_workflow_index_syncer(settings=settings, options=options):
        yield
        return
    syncer = WorkflowIndexSyncer(
        source=TemporalClientWorkflowIndexSource(client),
        writer=DatabaseProviderWorkflowIndexRepository(db_provider),
        namespace=settings.temporal_namespace,
        leader_id=unique_runtime_identity(f"{settings.instance_id}-{role_name}-wf-index"),
    )
    task = asyncio.create_task(
        syncer.run_forever(shutdown_event),
        name=f"workflow-index-syncer:{role_name}",
    )
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


__all__ = [
    "should_run_workflow_index_syncer",
    "workflow_index_syncer_lifespan",
]
