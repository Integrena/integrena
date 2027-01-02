"""Unit tests for ``WorkflowIndexSyncer`` covering bootstrap, R-01, R-04, R-05, and shutdown."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from seedwork import TransientError
from temporal.index import (
    WORKFLOW_INDEX_SYNC_TIMEOUT_CODE,
    WorkflowIndexSyncer,
    build_incremental_visibility_query,
)
from temporal.index.testing import InMemoryWorkflowIndex, InMemoryWorkflowIndexSource
from temporal.inspector import (
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)


def _make_exec(
    workflow_id: str,
    *,
    status: WorkflowExecutionStatus = WorkflowExecutionStatus.COMPLETED,
    start_time_utc: datetime | None = None,
    close_time_utc: datetime | None = None,
) -> WorkflowExecutionSummary:
    return WorkflowExecutionSummary(
        workflow_id=workflow_id,
        run_id=f"run-{workflow_id}",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        status=status,
        task_queue="default",
        start_time_utc=start_time_utc,
        close_time_utc=close_time_utc,
        execution_duration_ms=120,
        history_length=12,
    )


def _make_schedule(schedule_id: str) -> WorkflowScheduleSummary:
    return WorkflowScheduleSummary(
        schedule_id=schedule_id,
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        paused=False,
        notes=None,
        cadence_label="Every 15m",
        next_action_utc=datetime(2026, 12, 28, 12, 0, tzinfo=UTC),
        recent_action_count=4,
    )


@pytest.mark.unit
def test_build_incremental_visibility_query_applies_clock_skew_overlap() -> None:
    assert build_incremental_visibility_query(None) is None
    cursor = datetime(2026, 12, 28, 10, 0, 30, tzinfo=UTC)
    query = build_incremental_visibility_query(cursor, overlap_seconds=30.0)
    assert query == 'StartTime >= "2026-12-28T10:00:00Z" OR CloseTime >= "2026-12-28T10:00:00Z"'


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_bootstrap_populates_executions_schedules_cursor() -> None:
    now = datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC)
    source = InMemoryWorkflowIndexSource()
    source.execution_pages = [
        WorkflowExecutionPage(items=(_make_exec("wf-1", start_time_utc=now),), next_page_token="1"),
        WorkflowExecutionPage(
            items=(_make_exec("wf-2", start_time_utc=now),), next_page_token=None
        ),
    ]
    source.schedule_pages = [
        WorkflowSchedulePage(items=(_make_schedule("sched-1"),), next_page_token=None)
    ]
    writer = InMemoryWorkflowIndex()
    syncer = WorkflowIndexSyncer(
        source=source, writer=writer, namespace="default", leader_id="worker-1", clock=lambda: now
    )

    stats = (await syncer.sync_once()).unwrap()
    assert stats.acquired_lease is True
    assert stats.executions_upserted == 2
    assert stats.schedules_synced == 1
    assert stats.cursor_advanced_to_utc == now
    assert source.seen_queries == [None, None]
    assert set(writer.executions) == {"wf-1", "wf-2"}
    assert set(writer.schedules) == {"sched-1"}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_r01_preserves_cursor_on_execution_write_failure() -> None:
    t0 = datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC)
    t1 = t0 + timedelta(seconds=10)
    current = [t1]
    source = InMemoryWorkflowIndexSource()
    source.execution_pages = [
        WorkflowExecutionPage(
            items=(_make_exec("wf-missed", start_time_utc=t1),), next_page_token=None
        )
    ]
    writer = InMemoryWorkflowIndex()
    writer.cursor_utc = t0
    writer.fail_upsert_executions = TransientError(
        code="WORKFLOW_INDEX_WRITE_ERROR", message="simulated Postgres disconnect"
    )
    syncer = WorkflowIndexSyncer(
        source=source,
        writer=writer,
        namespace="default",
        leader_id="worker-1",
        clock=lambda: current[0],
    )

    assert (await syncer.sync_once()).is_err
    assert writer.cursor_utc == t0
    assert "wf-missed" not in writer.executions

    writer.fail_upsert_executions = None
    current[0] = t1 + timedelta(seconds=3)
    healed = (await syncer.sync_once()).unwrap()
    assert healed.executions_upserted == 1
    assert "wf-missed" in writer.executions
    assert writer.cursor_utc == current[0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_r01_preserves_cursor_on_schedule_write_failure() -> None:
    t0 = datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC)
    writer = InMemoryWorkflowIndex()
    writer.cursor_utc = t0
    writer.fail_sync_schedules = TransientError(
        code="WORKFLOW_INDEX_WRITE_ERROR", message="simulated schedule write error"
    )
    syncer = WorkflowIndexSyncer(
        source=InMemoryWorkflowIndexSource(),
        writer=writer,
        namespace="default",
        leader_id="worker-1",
        clock=lambda: t0 + timedelta(seconds=10),
    )

    assert (await syncer.sync_once()).is_err
    assert writer.cursor_utc == t0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_r04_ingests_terminal_runs_prunes_deleted_schedules() -> None:
    now = datetime(2026, 12, 28, 11, 0, 0, tzinfo=UTC)
    source = InMemoryWorkflowIndexSource()
    source.execution_pages = [
        WorkflowExecutionPage(
            items=(
                _make_exec(
                    "wf-term", status=WorkflowExecutionStatus.TERMINATED, close_time_utc=now
                ),
                _make_exec(
                    "wf-timeout", status=WorkflowExecutionStatus.TIMED_OUT, close_time_utc=now
                ),
            ),
            next_page_token=None,
        )
    ]
    source.schedule_pages = [
        WorkflowSchedulePage(items=(_make_schedule("sched-active"),), next_page_token=None)
    ]
    writer = InMemoryWorkflowIndex()
    writer.schedules["sched-deleted"] = _make_schedule("sched-deleted")
    syncer = WorkflowIndexSyncer(
        source=source, writer=writer, namespace="default", leader_id="worker-1", clock=lambda: now
    )

    stats = (await syncer.sync_once()).unwrap()
    assert stats.executions_upserted == 2
    assert writer.executions["wf-term"].status is WorkflowExecutionStatus.TERMINATED
    assert writer.executions["wf-timeout"].status is WorkflowExecutionStatus.TIMED_OUT
    assert list(writer.schedules) == ["sched-active"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_r05_leader_lease_prevents_duplicate_polling_allows_takeover() -> None:
    t0 = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)
    now = [t0]
    source_a = InMemoryWorkflowIndexSource()
    source_b = InMemoryWorkflowIndexSource()
    writer = InMemoryWorkflowIndex()
    syncer_a = WorkflowIndexSyncer(
        source=source_a,
        writer=writer,
        namespace="default",
        leader_id="worker-a",
        clock=lambda: now[0],
        lease_seconds=15.0,
    )
    syncer_b = WorkflowIndexSyncer(
        source=source_b,
        writer=writer,
        namespace="default",
        leader_id="worker-b",
        clock=lambda: now[0],
        lease_seconds=15.0,
    )

    assert (await syncer_a.sync_once()).unwrap().acquired_lease is True
    assert (await syncer_b.sync_once()).unwrap().acquired_lease is False
    assert source_b.execution_calls == 0
    assert source_b.schedule_calls == 0

    now[0] = t0 + timedelta(seconds=16)
    assert (await syncer_b.sync_once()).unwrap().acquired_lease is True
    assert source_b.execution_calls == 1
    assert (
        source_b.seen_queries[0]
        == 'StartTime >= "2026-12-28T11:59:30Z" OR CloseTime >= "2026-12-28T11:59:30Z"'
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_returns_error_when_temporal_source_unavailable() -> None:
    now = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)
    source = InMemoryWorkflowIndexSource()
    source.execution_error = TransientError(
        code="TEMPORAL_UNAVAILABLE", message="connection refused"
    )
    writer = InMemoryWorkflowIndex()
    syncer = WorkflowIndexSyncer(
        source=source, writer=writer, namespace="default", leader_id="worker-a", clock=lambda: now
    )

    res = await syncer.sync_once()
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"
    assert writer.cursor_utc is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_run_forever_exits_cleanly_on_shutdown() -> None:
    now = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)
    source = InMemoryWorkflowIndexSource()
    writer = InMemoryWorkflowIndex()
    syncer = WorkflowIndexSyncer(
        source=source,
        writer=writer,
        namespace="default",
        leader_id="worker-a",
        clock=lambda: now,
        sync_interval_seconds=0.25,
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(syncer.run_forever(shutdown))
    await asyncio.sleep(0.05)
    shutdown.set()
    await asyncio.wait_for(task, timeout=1.0)
    assert source.execution_calls >= 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_truncation_halts_cursor_preserves_schedules() -> None:
    t0 = datetime(2026, 12, 28, 13, 0, 0, tzinfo=UTC)
    source = InMemoryWorkflowIndexSource()
    source.execution_pages = [
        WorkflowExecutionPage(items=(_make_exec("wf-p1", start_time_utc=t0),), next_page_token="1"),
    ]
    source.schedule_pages = [
        WorkflowSchedulePage(items=(_make_schedule("sched-p1"),), next_page_token="1"),
    ]
    writer = InMemoryWorkflowIndex()
    writer.cursor_utc = t0 - timedelta(minutes=1)
    writer.schedules["sched-page2"] = _make_schedule("sched-page2")
    syncer = WorkflowIndexSyncer(
        source=source,
        writer=writer,
        namespace="default",
        leader_id="worker-1",
        clock=lambda: t0,
        max_execution_pages=1,
        max_schedule_pages=1,
    )

    stats = (await syncer.sync_once()).unwrap()
    assert stats.executions_truncated is True
    assert stats.schedules_truncated is True
    assert stats.cursor_advanced_to_utc is None
    assert writer.cursor_utc == t0 - timedelta(minutes=1)
    assert "wf-p1" in writer.executions
    assert set(writer.schedules) == {"sched-p1", "sched-page2"}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_syncer_times_out_when_temporal_fetch_stalls() -> None:
    now = datetime(2026, 12, 28, 13, 0, 0, tzinfo=UTC)
    source = InMemoryWorkflowIndexSource()
    source.delay_seconds = 0.25
    writer = InMemoryWorkflowIndex()
    syncer = WorkflowIndexSyncer(
        source=source,
        writer=writer,
        namespace="default",
        leader_id="worker-1",
        clock=lambda: now,
        fetch_timeout_seconds=0.05,
    )

    res = await syncer.sync_once()
    assert res.is_err
    assert res.unwrap_err().code == WORKFLOW_INDEX_SYNC_TIMEOUT_CODE
    assert writer.cursor_utc is None
