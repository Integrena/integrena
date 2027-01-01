"""Unit tests for ``temporal.index`` mappers, SQLAlchemy error boundaries, and provider wrapper."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import cast

import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort
from temporal.index import (
    WORKFLOW_INDEX_LEASE_ERROR_CODE,
    WORKFLOW_INDEX_UNAVAILABLE_CODE,
    WORKFLOW_INDEX_WRITE_ERROR_CODE,
    CatalogLatestLookupSpec,
    DatabaseProviderWorkflowIndexRepository,
    SqlAlchemyWorkflowIndexRepository,
    WorkflowExecutionIndexRecord,
    WorkflowScheduleIndexRecord,
    execution_record_to_summary,
    schedule_record_to_summary,
)
from temporal.index._mappers import (
    deduplicate_sorted_executions,
    deduplicate_sorted_schedules,
    escape_like_prefix,
    parse_execution_status,
)
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)


class _FailingAsyncSession:
    """Minimal typed fake raising ``OperationalError`` on any SQLAlchemy execution."""

    async def execute(self, statement: object) -> object:
        _ = statement
        raise OperationalError("SELECT 1", {}, RuntimeError("connection dropped"))

    async def flush(self) -> None:
        raise OperationalError("FLUSH", {}, RuntimeError("connection dropped"))


class _FakeSessionProvider(SessionProviderPort):
    def __init__(self, session: _FailingAsyncSession) -> None:
        self._session = session
        self.read_calls = 0
        self.write_calls = 0

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        self.read_calls += 1
        yield cast(AsyncSession, self._session)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        self.write_calls += 1
        yield cast(AsyncSession, self._session)

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        self.read_calls += 1
        yield cast(AsyncSession, self._session)


def _sample_exec(wf_id: str) -> WorkflowExecutionSummary:
    return WorkflowExecutionSummary(
        workflow_id=wf_id,
        run_id="run-1",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        status=WorkflowExecutionStatus.RUNNING,
        task_queue="default",
        start_time_utc=datetime(2026, 12, 28, 9, 0, tzinfo=UTC),
        close_time_utc=None,
        execution_duration_ms=None,
        history_length=3,
    )


def _sample_sched(sched_id: str) -> WorkflowScheduleSummary:
    return WorkflowScheduleSummary(
        schedule_id=sched_id,
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        paused=False,
        notes="hourly",
        cadence_label="Every 1h",
        next_action_utc=datetime(2026, 12, 28, 10, 0, tzinfo=UTC),
        recent_action_count=2,
    )


@pytest.mark.unit
def test_parse_execution_status_falls_back_to_unknown() -> None:
    assert parse_execution_status("COMPLETED") is WorkflowExecutionStatus.COMPLETED
    assert parse_execution_status("TOTALLY_NEW_STATUS") is WorkflowExecutionStatus.UNKNOWN


@pytest.mark.unit
def test_escape_like_prefix_escapes_sql_wildcards() -> None:
    assert escape_like_prefix("sync:conn_1%a\\b-") == "sync:conn\\_1\\%a\\\\b-%"


@pytest.mark.unit
def test_deduplicate_sorted_executions_sorts_deterministically() -> None:
    items = [_sample_exec("wf-b"), _sample_exec("   "), _sample_exec("wf-a"), _sample_exec("wf-b")]
    deduped = deduplicate_sorted_executions(items)
    assert [item.workflow_id for item in deduped] == ["wf-a", "wf-b"]


@pytest.mark.unit
def test_deduplicate_sorted_schedules_sorts_deterministically() -> None:
    items = [_sample_sched("s-2"), _sample_sched(""), _sample_sched("s-1"), _sample_sched("s-2")]
    deduped = deduplicate_sorted_schedules(items)
    assert [item.schedule_id for item in deduped] == ["s-1", "s-2"]


@pytest.mark.unit
def test_orm_record_mappers_project_all_fields() -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    exec_row = WorkflowExecutionIndexRecord(
        workflow_id="wf-map-1",
        run_id="run-map-1",
        workflow_type="sample.EscalationWorkflow",
        status="COMPLETED",
        task_queue="critical",
        start_time_utc=now,
        close_time_utc=now,
        execution_duration_ms=42,
        history_length=7,
        synced_at_utc=now,
    )
    exec_dto = execution_record_to_summary(exec_row)
    assert exec_dto.workflow_id == "wf-map-1"
    assert exec_dto.status is WorkflowExecutionStatus.COMPLETED
    assert exec_dto.execution_duration_ms == 42

    sched_row = WorkflowScheduleIndexRecord(
        schedule_id="sched-map-1",
        workflow_type="energy.OutageEscalationSweepWorkflow",
        paused=True,
        notes="maintenance",
        cadence_label="Every 5m",
        next_action_utc=now,
        recent_action_count=9,
        synced_at_utc=now,
    )
    sched_dto = schedule_record_to_summary(sched_row)
    assert sched_dto.schedule_id == "sched-map-1"
    assert sched_dto.paused is True
    assert sched_dto.notes == "maintenance"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_repository_empty_inputs_short_circuit_without_db_call() -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    repo = SqlAlchemyWorkflowIndexRepository(cast(AsyncSession, _FailingAsyncSession()))
    assert (await repo.get_latest_executions_for_catalog(())).unwrap() == {}
    assert (await repo.upsert_executions((), synced_at_utc=now)).unwrap() == 0
    assert (
        await repo.insert_execution_if_absent(_sample_exec("  "), synced_at_utc=now)
    ).unwrap() is False
    assert (
        await repo.update_execution_status(
            workflow_id="  ",
            status=WorkflowExecutionStatus.CANCELED,
            close_time_utc=now,
            synced_at_utc=now,
        )
    ).is_ok
    assert (await repo.upsert_schedule_summary(_sample_sched("  "), synced_at_utc=now)).is_ok
    assert (
        await repo.set_schedule_paused(schedule_id=" ", paused=True, notes=None, synced_at_utc=now)
    ).is_ok
    assert (await repo.delete_schedule(schedule_id=" ")).is_ok


@pytest.mark.unit
@pytest.mark.asyncio
async def test_repository_maps_sqlalchemy_errors_to_transient_error() -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    provider = _FakeSessionProvider(_FailingAsyncSession())
    repo = DatabaseProviderWorkflowIndexRepository(provider)

    assert (await repo.upsert_executions((), synced_at_utc=now)).unwrap() == 0
    assert provider.write_calls == 0

    spec = CatalogLatestLookupSpec(key="0", workflow_type="sample.EscalationWorkflow")
    assert (
        await repo.get_latest_executions_for_catalog((spec,))
    ).unwrap_err().code == WORKFLOW_INDEX_UNAVAILABLE_CODE
    assert (await repo.list_schedules()).unwrap_err().code == WORKFLOW_INDEX_UNAVAILABLE_CODE
    assert (
        await repo.upsert_executions((_sample_exec("wf-1"),), synced_at_utc=now)
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.insert_execution_if_absent(_sample_exec("wf-1"), synced_at_utc=now)
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.update_execution_status(
            workflow_id="wf-1",
            status=WorkflowExecutionStatus.TERMINATED,
            close_time_utc=now,
            synced_at_utc=now,
        )
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.sync_schedules_snapshot((_sample_sched("s-1"),), synced_at_utc=now)
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.upsert_schedule_summary(_sample_sched("s-1"), synced_at_utc=now)
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.set_schedule_paused(schedule_id="s-1", paused=True, notes="x", synced_at_utc=now)
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.delete_schedule(schedule_id="s-1")
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert (
        await repo.try_acquire_leader_lease(
            namespace="default", leader_id="w-1", now_utc=now, lease_seconds=15.0
        )
    ).unwrap_err().code == WORKFLOW_INDEX_LEASE_ERROR_CODE
    assert (
        await repo.get_visibility_cursor(namespace="default")
    ).unwrap_err().code == WORKFLOW_INDEX_UNAVAILABLE_CODE
    assert (
        await repo.advance_visibility_cursor(
            namespace="default", leader_id="w-1", cursor_utc=now, updated_at_utc=now
        )
    ).unwrap_err().code == WORKFLOW_INDEX_WRITE_ERROR_CODE
    assert provider.read_calls == 3
    assert provider.write_calls == 9

    snap_res = await repo.get_catalog_snapshot((spec,))
    assert snap_res.is_err
    assert snap_res.unwrap_err().code == WORKFLOW_INDEX_UNAVAILABLE_CODE
    # Single-session guarantee: get_catalog_snapshot consumes exactly ONE DB session checkout
    assert provider.read_calls == 4
