"""Pure Hexagonal Ports, Constants, and DTOs for the PostgreSQL CQRS Workflow & Schedule Index."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from seedwork import DomainError, Result
from temporal.inspector import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

DEFAULT_TEMPORAL_NAMESPACE = "default"
WORKFLOW_INDEX_UNAVAILABLE_CODE = "WORKFLOW_INDEX_UNAVAILABLE"
WORKFLOW_INDEX_WRITE_ERROR_CODE = "WORKFLOW_INDEX_WRITE_ERROR"
WORKFLOW_INDEX_LEASE_ERROR_CODE = "WORKFLOW_INDEX_LEASE_ERROR"
WORKFLOW_INDEX_SYNC_TIMEOUT_CODE = "WORKFLOW_INDEX_SYNC_TIMEOUT"


class ScheduleSnapshotMode(StrEnum):
    """Explicit write mode for ``WorkflowIndexWritePort.sync_schedules_snapshot``."""

    REPLACE_ALL = "replace_all"
    UPSERT_ONLY = "upsert_only"


@dataclass(frozen=True, slots=True)
class CatalogLatestLookupSpec:
    """One catalog lookup entry resolved in batch against ``workflow_executions_index``."""

    key: str
    workflow_type: str
    workflow_id_prefix: str | None = None


@dataclass(frozen=True, slots=True)
class WorkflowIndexSyncStats:
    """Telemetry summary returned by one ``WorkflowIndexSyncer.sync_once()`` tick."""

    acquired_lease: bool
    executions_upserted: int = 0
    schedules_synced: int = 0
    cursor_advanced_to_utc: datetime | None = None
    executions_truncated: bool = False
    schedules_truncated: bool = False


class WorkflowIndexReadPort(Protocol):
    """Read-only CQRS port serving Operations Cockpit workflow & schedule listings from PostgreSQL."""

    async def get_latest_executions_for_catalog(
        self,
        specs: Sequence[CatalogLatestLookupSpec],
    ) -> Result[dict[str, WorkflowExecutionSummary], DomainError]: ...

    async def list_schedules(
        self,
        *,
        limit: int = 500,
    ) -> Result[tuple[WorkflowScheduleSummary, ...], DomainError]: ...

    async def get_catalog_snapshot(
        self,
        specs: Sequence[CatalogLatestLookupSpec],
        *,
        schedule_limit: int = 500,
    ) -> Result[
        tuple[tuple[WorkflowScheduleSummary, ...], dict[str, WorkflowExecutionSummary]],
        DomainError,
    ]: ...

    async def get_execution_by_id(
        self, workflow_id: str
    ) -> Result[WorkflowExecutionSummary | None, DomainError]: ...

    async def list_executions(
        self,
        *,
        workflow_type: str | None = None,
        match_filters: Sequence[tuple[str, str | None]] | None = None,
        status: WorkflowExecutionStatus | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Result[tuple[WorkflowExecutionSummary, ...], DomainError]: ...


class WorkflowIndexWritePort(Protocol):
    """Write-side CQRS port updated by the background syncer and optimistic API write-through."""

    async def upsert_executions(
        self,
        executions: Sequence[WorkflowExecutionSummary],
        *,
        synced_at_utc: datetime,
    ) -> Result[int, DomainError]: ...

    async def insert_execution_if_absent(
        self,
        execution: WorkflowExecutionSummary,
        *,
        synced_at_utc: datetime,
    ) -> Result[bool, DomainError]: ...

    async def update_execution_status(
        self,
        *,
        workflow_id: str,
        status: WorkflowExecutionStatus,
        close_time_utc: datetime,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]: ...

    async def sync_schedules_snapshot(
        self,
        schedules: Sequence[WorkflowScheduleSummary],
        *,
        synced_at_utc: datetime,
        mode: ScheduleSnapshotMode = ScheduleSnapshotMode.REPLACE_ALL,
    ) -> Result[int, DomainError]: ...

    async def upsert_schedule_summary(
        self,
        schedule: WorkflowScheduleSummary,
        *,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]: ...

    async def set_schedule_paused(
        self,
        *,
        schedule_id: str,
        paused: bool,
        notes: str | None,
        synced_at_utc: datetime,
    ) -> Result[None, DomainError]: ...

    async def delete_schedule(
        self,
        *,
        schedule_id: str,
    ) -> Result[None, DomainError]: ...

    async def try_acquire_leader_lease(
        self,
        *,
        namespace: str,
        leader_id: str,
        now_utc: datetime,
        lease_seconds: float,
    ) -> Result[bool, DomainError]: ...

    async def get_visibility_cursor(
        self,
        *,
        namespace: str,
    ) -> Result[datetime | None, DomainError]: ...

    async def advance_visibility_cursor(
        self,
        *,
        namespace: str,
        leader_id: str,
        cursor_utc: datetime,
        updated_at_utc: datetime,
    ) -> Result[None, DomainError]: ...


__all__ = [
    "DEFAULT_TEMPORAL_NAMESPACE",
    "WORKFLOW_INDEX_LEASE_ERROR_CODE",
    "WORKFLOW_INDEX_SYNC_TIMEOUT_CODE",
    "WORKFLOW_INDEX_UNAVAILABLE_CODE",
    "WORKFLOW_INDEX_WRITE_ERROR_CODE",
    "CatalogLatestLookupSpec",
    "ScheduleSnapshotMode",
    "WorkflowIndexReadPort",
    "WorkflowIndexSyncStats",
    "WorkflowIndexWritePort",
]
