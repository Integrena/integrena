"""Async context manager supervising the background ``WorkflowIndexSyncer`` task."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import datetime

import structlog
from temporalio.client import Client

from config import RuntimeSettings, TenancyMode
from correlation import (
    DatabaseProviderWorkflowLinkRepository,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from database import SessionProviderPort
from security import scrub_string_value
from seedwork import DomainError, Result
from temporal import WorkflowExecutionStatus, WorkflowExecutionSummary
from temporal.index import (
    DatabaseProviderWorkflowIndexRepository,
    TemporalClientWorkflowIndexSource,
    WorkflowIndexSyncer,
)
from worker._identity import unique_runtime_identity
from worker.cli import WorkerCliOptions, WorkerTierOption

logger = structlog.get_logger(__name__)

_TERMINAL_LINK_STATUS_BY_EXECUTION: dict[WorkflowExecutionStatus, WorkflowLinkStatus] = {
    WorkflowExecutionStatus.COMPLETED: WorkflowLinkStatus.COMPLETED,
    WorkflowExecutionStatus.FAILED: WorkflowLinkStatus.FAILED,
    WorkflowExecutionStatus.CANCELED: WorkflowLinkStatus.FAILED,
    WorkflowExecutionStatus.TERMINATED: WorkflowLinkStatus.FAILED,
    WorkflowExecutionStatus.TIMED_OUT: WorkflowLinkStatus.FAILED,
}


def build_workflow_link_reconciliation_hook(
    link_repo: WorkflowLinkRepositoryPort,
) -> Callable[[Sequence[WorkflowExecutionSummary]], Awaitable[Result[None, DomainError]]]:
    """Build a post-sync hook that transitions linked children to terminal statuses."""

    async def _reconcile(
        executions: Sequence[WorkflowExecutionSummary],
    ) -> Result[None, DomainError]:
        terminal_children: dict[str, tuple[WorkflowLinkStatus, datetime | None]] = {}
        for item in executions:
            target_status = _TERMINAL_LINK_STATUS_BY_EXECUTION.get(item.status)
            if target_status is not None:
                terminal_children[item.workflow_id] = (target_status, item.close_time_utc)
        if not terminal_children:
            return Result.ok(None)
        res = await link_repo.reconcile_terminal_children(child_statuses=terminal_children)
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "workflow_link_reconciliation_failed",
                error_code=err.code,
                error_message=scrub_string_value(err.message),
                candidate_count=len(terminal_children),
            )
            return Result.fail(err)
        return Result.ok(None)

    return _reconcile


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
    link_repo = DatabaseProviderWorkflowLinkRepository(db_provider)
    syncer = WorkflowIndexSyncer(
        source=TemporalClientWorkflowIndexSource(client),
        writer=DatabaseProviderWorkflowIndexRepository(db_provider),
        namespace=settings.temporal_namespace,
        leader_id=unique_runtime_identity(f"{settings.instance_id}-{role_name}-wf-index"),
        on_executions_synced=build_workflow_link_reconciliation_hook(link_repo),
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
    "build_workflow_link_reconciliation_hook",
    "should_run_workflow_index_syncer",
    "workflow_index_syncer_lifespan",
]
