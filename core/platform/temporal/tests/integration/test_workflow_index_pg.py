"""Narrow PostgreSQL 16 SAVEPOINT integration tests for ``temporal.index`` (R-03, R-04, R-05)."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider
from temporal.index import (
    CatalogLatestLookupSpec,
    ScheduleSnapshotMode,
    SqlAlchemyWorkflowIndexRepository,
)
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()


def _exec(
    workflow_id: str,
    workflow_type: str,
    status: WorkflowExecutionStatus,
    start_time_utc: datetime,
) -> WorkflowExecutionSummary:
    return WorkflowExecutionSummary(
        workflow_id=workflow_id,
        run_id=f"run-{workflow_id}",
        workflow_type=workflow_type,
        status=status,
        task_queue="default",
        start_time_utc=start_time_utc,
        close_time_utc=start_time_utc if status is WorkflowExecutionStatus.COMPLETED else None,
        execution_duration_ms=250 if status is WorkflowExecutionStatus.COMPLETED else None,
        history_length=10,
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_r03_catalog_latest_executions_resolves_type_prefix_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowIndexRepository(db_session)
    t1 = datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 28, 10, 5, 0, tzinfo=UTC)
    t3 = datetime(2026, 12, 28, 10, 10, 0, tzinfo=UTC)

    rows = (
        _exec("pg-outage-old", "sample.EscalationWorkflow", WorkflowExecutionStatus.COMPLETED, t1),
        _exec("pg-outage-new", "sample.EscalationWorkflow", WorkflowExecutionStatus.RUNNING, t2),
        _exec(
            "sync:conn_1:ent_a-run1",
            "platform.ConnectionEntitySyncWorkflow",
            WorkflowExecutionStatus.COMPLETED,
            t1,
        ),
        _exec(
            "sync:conn_1:ent_a-run2",
            "platform.ConnectionEntitySyncWorkflow",
            WorkflowExecutionStatus.FAILED,
            t3,
        ),
        # Underscore wildcard trap: connX1 MUST NOT match prefix "sync:conn_1:ent_a"
        _exec(
            "sync:connX1:ent_a-run9",
            "platform.ConnectionEntitySyncWorkflow",
            WorkflowExecutionStatus.COMPLETED,
            t3 + timedelta(minutes=1),
        ),
        _exec(
            "sync:conn_2:ent_b-run1",
            "platform.ConnectionEntitySyncWorkflow",
            WorkflowExecutionStatus.COMPLETED,
            t2,
        ),
    )
    assert (await repo.upsert_executions(rows, synced_at_utc=t3)).unwrap() == 6

    specs = (
        CatalogLatestLookupSpec(key="static-outage", workflow_type="sample.EscalationWorkflow"),
        CatalogLatestLookupSpec(key="static-missing", workflow_type="energy.NonExistentWorkflow"),
        CatalogLatestLookupSpec(
            key="sync-conn1-enta",
            workflow_type="platform.ConnectionEntitySyncWorkflow",
            workflow_id_prefix="sync:conn_1:ent_a",
        ),
        CatalogLatestLookupSpec(
            key="sync-conn2-entb",
            workflow_type="platform.ConnectionEntitySyncWorkflow",
            workflow_id_prefix="sync:conn_2:ent_b",
        ),
    )
    latest = (await repo.get_latest_executions_for_catalog(specs)).unwrap()
    assert latest["static-outage"].workflow_id == "pg-outage-new"
    assert latest["static-outage"].status is WorkflowExecutionStatus.RUNNING
    assert "static-missing" not in latest
    assert latest["sync-conn1-enta"].workflow_id == "sync:conn_1:ent_a-run2"
    assert latest["sync-conn1-enta"].status is WorkflowExecutionStatus.FAILED
    assert latest["sync-conn2-entb"].workflow_id == "sync:conn_2:ent_b-run1"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_r05_atomic_leader_lease_blocks_peer_until_expiry_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowIndexRepository(db_session)
    ns = "pg-test-lease-ns"
    t0 = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)

    assert (
        await repo.try_acquire_leader_lease(
            namespace=ns, leader_id="worker-a", now_utc=t0, lease_seconds=15.0
        )
    ).unwrap() is True

    # Competing replica is rejected while lease is active
    assert (
        await repo.try_acquire_leader_lease(
            namespace=ns,
            leader_id="worker-b",
            now_utc=t0 + timedelta(seconds=5),
            lease_seconds=15.0,
        )
    ).unwrap() is False

    # Stale/non-leader cannot advance cursor
    assert (
        await repo.advance_visibility_cursor(
            namespace=ns,
            leader_id="worker-b",
            cursor_utc=t0 + timedelta(seconds=5),
            updated_at_utc=t0 + timedelta(seconds=5),
        )
    ).is_ok
    assert (await repo.get_visibility_cursor(namespace=ns)).unwrap() is None

    # Active leader advances cursor cleanly
    assert (
        await repo.advance_visibility_cursor(
            namespace=ns,
            leader_id="worker-a",
            cursor_utc=t0 + timedelta(seconds=6),
            updated_at_utc=t0 + timedelta(seconds=6),
        )
    ).is_ok
    assert (await repo.get_visibility_cursor(namespace=ns)).unwrap() == t0 + timedelta(seconds=6)

    # After lease expires, worker-b takes over cleanly
    assert (
        await repo.try_acquire_leader_lease(
            namespace=ns,
            leader_id="worker-b",
            now_utc=t0 + timedelta(seconds=16),
            lease_seconds=15.0,
        )
    ).unwrap() is True


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_update_execution_status_preserves_workflow_metadata_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowIndexRepository(db_session)
    t0 = datetime(2026, 12, 28, 13, 0, 0, tzinfo=UTC)
    t1 = t0 + timedelta(seconds=30)

    initial = _exec("pg-status-wf-1", "energy.ReplayWorkflow", WorkflowExecutionStatus.RUNNING, t0)
    assert (await repo.upsert_executions((initial,), synced_at_utc=t0)).unwrap() == 1
    assert (
        await repo.update_execution_status(
            workflow_id="pg-status-wf-1",
            status=WorkflowExecutionStatus.TERMINATED,
            close_time_utc=t1,
            synced_at_utc=t1,
        )
    ).is_ok

    found = (
        await repo.get_latest_executions_for_catalog(
            (CatalogLatestLookupSpec(key="k", workflow_type="energy.ReplayWorkflow"),)
        )
    ).unwrap()
    assert found["k"].workflow_id == "pg-status-wf-1"
    assert found["k"].workflow_type == "energy.ReplayWorkflow"
    assert found["k"].start_time_utc == t0
    assert found["k"].status is WorkflowExecutionStatus.TERMINATED
    assert found["k"].close_time_utc == t1

    # Optimistic insert-if-absent MUST NOT clobber an already indexed terminal row
    late_running = _exec(
        "pg-status-wf-1", "energy.ReplayWorkflow", WorkflowExecutionStatus.RUNNING, t1
    )
    assert (await repo.insert_execution_if_absent(late_running, synced_at_utc=t1)).unwrap() is False
    fresh_running = _exec(
        "pg-status-wf-2", "energy.ReplayWorkflow", WorkflowExecutionStatus.RUNNING, t1
    )
    assert (await repo.insert_execution_if_absent(fresh_running, synced_at_utc=t1)).unwrap() is True


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_r04_sync_schedules_snapshot_prunes_deleted_schedules_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowIndexRepository(db_session)
    t0 = datetime(2026, 12, 28, 14, 0, 0, tzinfo=UTC)
    assert (await repo.sync_schedules_snapshot((), synced_at_utc=t0)).is_ok
    sched_a = WorkflowScheduleSummary(
        schedule_id="pg-sched-a",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        paused=False,
        notes=None,
        cadence_label="Every 15m",
        next_action_utc=t0 + timedelta(minutes=15),
        recent_action_count=2,
    )
    sched_b = WorkflowScheduleSummary(
        schedule_id="pg-sched-b",
        workflow_type="energy.OutageEscalationSweepWorkflow",
        paused=False,
        notes=None,
        cadence_label="Every 5m",
        next_action_utc=t0 + timedelta(minutes=5),
        recent_action_count=7,
    )
    assert (await repo.upsert_schedule_summary(sched_a, synced_at_utc=t0)).is_ok
    assert (
        await repo.set_schedule_paused(
            schedule_id="pg-sched-a", paused=True, notes="maintenance", synced_at_utc=t0
        )
    ).is_ok
    listed = (await repo.list_schedules()).unwrap()
    by_id = {item.schedule_id: item for item in listed}
    assert by_id["pg-sched-a"].paused is True
    assert by_id["pg-sched-a"].notes == "maintenance"

    # Non-pruning snapshot preserves existing schedules (truncated pagination safety)
    assert (
        await repo.sync_schedules_snapshot(
            (sched_b,), synced_at_utc=t0, mode=ScheduleSnapshotMode.UPSERT_ONLY
        )
    ).unwrap() == 1
    assert {item.schedule_id for item in (await repo.list_schedules()).unwrap()} == {
        "pg-sched-a",
        "pg-sched-b",
    }

    # Pruning snapshot with only sched_b removes sched_a
    assert (await repo.sync_schedules_snapshot((sched_b,), synced_at_utc=t0)).unwrap() == 1
    remaining = (await repo.list_schedules()).unwrap()
    assert [item.schedule_id for item in remaining] == ["pg-sched-b"]

    assert (await repo.delete_schedule(schedule_id="pg-sched-b")).is_ok
    assert (await repo.list_schedules()).unwrap() == ()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_catalog_snapshot_reads_unified_index_in_one_session_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowIndexRepository(db_session)
    t0 = datetime(2026, 12, 28, 15, 0, 0, tzinfo=UTC)
    sched = WorkflowScheduleSummary(
        schedule_id="pg-snap-sched",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        paused=False,
        notes=None,
        cadence_label="Every 10m",
        next_action_utc=t0 + timedelta(minutes=10),
        recent_action_count=1,
    )
    exec_row = _exec(
        "sync:snap_conn:snap_ent-1",
        "platform.ConnectionEntitySyncWorkflow",
        WorkflowExecutionStatus.COMPLETED,
        t0,
    )
    assert (await repo.upsert_schedule_summary(sched, synced_at_utc=t0)).is_ok
    assert (await repo.upsert_executions((exec_row,), synced_at_utc=t0)).unwrap() == 1

    specs = (
        CatalogLatestLookupSpec(
            key="snap-0",
            workflow_type="platform.ConnectionEntitySyncWorkflow",
            workflow_id_prefix="sync:snap_conn:snap_ent",
        ),
    )
    schedules, latest = (await repo.get_catalog_snapshot(specs)).unwrap()
    assert any(item.schedule_id == "pg-snap-sched" for item in schedules)
    assert latest["snap-0"].workflow_id == "sync:snap_conn:snap_ent-1"
