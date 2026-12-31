"""Unit tests for WorkflowIndexSyncer post-sync Result hooks."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from seedwork import DomainError, Result, TransientError
from temporal.index.syncer import WorkflowIndexSyncer
from temporal.index.testing import InMemoryWorkflowIndex, InMemoryWorkflowIndexSource
from temporal.inspector import (
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
)

_NOW = datetime(2026, 12, 28, 14, 0, 0, tzinfo=UTC)


def _make_exec(workflow_id: str, *, status: WorkflowExecutionStatus) -> WorkflowExecutionSummary:
    return WorkflowExecutionSummary(
        workflow_id=workflow_id,
        run_id=f"run-{workflow_id}",
        workflow_type="orders.CallbackWorkflow",
        status=status,
        task_queue="default",
        start_time_utc=_NOW,
        close_time_utc=_NOW,
        execution_duration_ms=100,
        history_length=8,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_invokes_on_executions_synced_hook_after_upsert() -> None:
    source = InMemoryWorkflowIndexSource()
    source.execution_pages = [
        WorkflowExecutionPage(
            items=(
                _make_exec("wf-hook-1", status=WorkflowExecutionStatus.COMPLETED),
                _make_exec("wf-hook-2", status=WorkflowExecutionStatus.FAILED),
            ),
            next_page_token=None,
        )
    ]
    seen_ids: list[str] = []

    async def _on_synced(batch: Sequence[WorkflowExecutionSummary]) -> Result[None, DomainError]:
        for item in batch:
            seen_ids.append(item.workflow_id)
        return Result.ok(None)

    syncer = WorkflowIndexSyncer(
        source=source,
        writer=InMemoryWorkflowIndex(),
        namespace="default",
        leader_id="worker-1",
        clock=lambda: _NOW,
        on_executions_synced=_on_synced,
    )

    stats = (await syncer.sync_once()).unwrap()
    assert stats.executions_upserted == 2
    assert seen_ids == ["wf-hook-1", "wf-hook-2"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_completes_tick_when_post_sync_hook_returns_domain_error() -> None:
    source = InMemoryWorkflowIndexSource()
    source.execution_pages = [
        WorkflowExecutionPage(
            items=(_make_exec("wf-hook-err", status=WorkflowExecutionStatus.COMPLETED),),
            next_page_token=None,
        )
    ]

    async def _failing_hook(
        _batch: Sequence[WorkflowExecutionSummary],
    ) -> Result[None, DomainError]:
        return Result.fail(
            TransientError(
                code="WORKFLOW_LINK_RECONCILE_FAILED",
                message="simulated transient reconcile failure",
                remediation_hint="Retry on next tick.",
            )
        )

    writer = InMemoryWorkflowIndex()
    syncer = WorkflowIndexSyncer(
        source=source,
        writer=writer,
        namespace="default",
        leader_id="worker-1",
        clock=lambda: _NOW,
        on_executions_synced=_failing_hook,
    )

    stats = (await syncer.sync_once()).unwrap()
    assert stats.executions_upserted == 1
    assert writer.cursor_utc == _NOW
