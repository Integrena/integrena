"""Replay-safe, lease-elected incremental Temporal Visibility & Schedule syncer."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

import structlog
from temporalio.client import Client

from security import scrub_string_value
from seedwork import DomainError, Result, TransientError
from temporal.index.ports import (
    DEFAULT_TEMPORAL_NAMESPACE,
    WORKFLOW_INDEX_SYNC_TIMEOUT_CODE,
    ScheduleSnapshotMode,
    WorkflowIndexSyncStats,
    WorkflowIndexWritePort,
)
from temporal.inspector import (
    TemporalWorkflowInspector,
    WorkflowExecutionPage,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)

logger = structlog.get_logger(__name__)

DEFAULT_SYNC_INTERVAL_SECONDS = 3.0
DEFAULT_CLOCK_SKEW_OVERLAP_SECONDS = 30.0
DEFAULT_LEADER_LEASE_SECONDS = 15.0
DEFAULT_FETCH_TIMEOUT_SECONDS = 10.0
DEFAULT_LEADER_ID = "workflow-index-syncer"
DEFAULT_SYNC_PAGE_SIZE = 100
DEFAULT_MAX_EXECUTION_PAGES = 10
DEFAULT_MAX_SCHEDULE_PAGES = 10


def _utc_now() -> datetime:
    return datetime.now(UTC)


def format_temporal_visibility_iso(ts_utc: datetime) -> str:
    """Format a timezone-aware datetime as RFC3339 UTC for Temporal Visibility queries."""
    return ts_utc.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_incremental_visibility_query(
    cursor_utc: datetime | None,
    *,
    overlap_seconds: float = DEFAULT_CLOCK_SKEW_OVERLAP_SECONDS,
) -> str | None:
    """Build an incremental StartTime/CloseTime Temporal Visibility filter with clock-skew overlap."""
    if cursor_utc is None:
        return None
    window = cursor_utc.astimezone(UTC) - timedelta(seconds=max(0.0, overlap_seconds))
    iso = format_temporal_visibility_iso(window)
    return f'StartTime >= "{iso}" OR CloseTime >= "{iso}"'


class WorkflowIndexSourcePort(Protocol):
    """Minimal read-only Temporal Visibility & Schedule source port for ``WorkflowIndexSyncer``."""

    async def list_executions_page(
        self,
        *,
        extra_query: str | None,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowExecutionPage, DomainError]: ...

    async def list_schedules_page(
        self,
        *,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowSchedulePage, DomainError]: ...


class TemporalClientWorkflowIndexSource(WorkflowIndexSourcePort):
    """Production ``WorkflowIndexSourcePort`` backed by ``TemporalWorkflowInspector`` + ``Client``."""

    def __init__(
        self,
        client: Client,
        *,
        inspector: TemporalWorkflowInspector | None = None,
    ) -> None:
        self._client = client
        self._inspector = inspector or TemporalWorkflowInspector()

    async def list_executions_page(
        self,
        *,
        extra_query: str | None,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await self._inspector.list_workflows(
            self._client,
            extra_query=extra_query,
            page_size=page_size,
            next_page_token=next_page_token,
        )

    async def list_schedules_page(
        self,
        *,
        page_size: int,
        next_page_token: str | None,
    ) -> Result[WorkflowSchedulePage, DomainError]:
        return await self._inspector.list_schedules(
            self._client,
            page_size=page_size,
            next_page_token=next_page_token,
        )


class WorkflowIndexSyncer:
    """Lease-elected incremental syncer projecting Temporal executions & schedules to PostgreSQL.

    Executes completely outside Temporal's workflow sandbox (100% replay-safe), bounds every
    Temporal fetch phase strictly below ``lease_seconds``, holds ZERO open DB transactions during
    Temporal gRPC calls, and refuses to prune schedules or advance cursors on truncated pages.
    """

    def __init__(
        self,
        *,
        source: WorkflowIndexSourcePort,
        writer: WorkflowIndexWritePort,
        namespace: str,
        leader_id: str,
        clock: Callable[[], datetime] = _utc_now,
        sync_interval_seconds: float = DEFAULT_SYNC_INTERVAL_SECONDS,
        overlap_seconds: float = DEFAULT_CLOCK_SKEW_OVERLAP_SECONDS,
        lease_seconds: float = DEFAULT_LEADER_LEASE_SECONDS,
        fetch_timeout_seconds: float = DEFAULT_FETCH_TIMEOUT_SECONDS,
        page_size: int = DEFAULT_SYNC_PAGE_SIZE,
        max_execution_pages: int = DEFAULT_MAX_EXECUTION_PAGES,
        max_schedule_pages: int = DEFAULT_MAX_SCHEDULE_PAGES,
    ) -> None:
        self._source = source
        self._writer = writer
        self._namespace = namespace.strip() or DEFAULT_TEMPORAL_NAMESPACE
        self._leader_id = leader_id.strip() or DEFAULT_LEADER_ID
        self._clock = clock
        self._sync_interval_seconds = max(0.25, sync_interval_seconds)
        self._overlap_seconds = max(0.0, overlap_seconds)
        self._lease_seconds = max(2.0, lease_seconds)
        self._fetch_timeout_seconds = max(
            0.05, min(fetch_timeout_seconds, self._lease_seconds - 1.0)
        )
        self._page_size = max(1, min(page_size, 100))
        self._max_execution_pages = max(1, max_execution_pages)
        self._max_schedule_pages = max(1, max_schedule_pages)

    async def _fetch_executions(
        self,
        extra_query: str | None,
    ) -> Result[tuple[tuple[WorkflowExecutionSummary, ...], bool], DomainError]:
        collected: list[WorkflowExecutionSummary] = []
        token: str | None = None
        truncated = False
        for _ in range(self._max_execution_pages):
            page_res = await self._source.list_executions_page(
                extra_query=extra_query,
                page_size=self._page_size,
                next_page_token=token,
            )
            if page_res.is_err:
                return Result.fail(page_res.unwrap_err())
            page = page_res.unwrap()
            collected.extend(page.items)
            if not page.next_page_token:
                break
            token = page.next_page_token
        else:
            truncated = token is not None
        return Result.ok((tuple(collected), truncated))

    async def _fetch_schedules(
        self,
    ) -> Result[tuple[tuple[WorkflowScheduleSummary, ...], bool], DomainError]:
        collected: list[WorkflowScheduleSummary] = []
        token: str | None = None
        truncated = False
        for _ in range(self._max_schedule_pages):
            page_res = await self._source.list_schedules_page(
                page_size=self._page_size,
                next_page_token=token,
            )
            if page_res.is_err:
                return Result.fail(page_res.unwrap_err())
            page = page_res.unwrap()
            collected.extend(page.items)
            if not page.next_page_token:
                break
            token = page.next_page_token
        else:
            truncated = token is not None
        return Result.ok((tuple(collected), truncated))

    async def sync_once(self) -> Result[WorkflowIndexSyncStats, DomainError]:
        """Run one lease-guarded incremental Visibility & Schedule sync tick."""
        sync_started_at = self._clock().astimezone(UTC)
        lease_res = await self._writer.try_acquire_leader_lease(
            namespace=self._namespace,
            leader_id=self._leader_id,
            now_utc=sync_started_at,
            lease_seconds=self._lease_seconds,
        )
        if lease_res.is_err:
            return Result.fail(lease_res.unwrap_err())
        if not lease_res.unwrap():
            return Result.ok(WorkflowIndexSyncStats(acquired_lease=False))

        cursor_res = await self._writer.get_visibility_cursor(namespace=self._namespace)
        if cursor_res.is_err:
            return Result.fail(cursor_res.unwrap_err())

        extra_query = build_incremental_visibility_query(
            cursor_res.unwrap(),
            overlap_seconds=self._overlap_seconds,
        )
        try:
            exec_res, sched_res = await asyncio.wait_for(
                asyncio.gather(self._fetch_executions(extra_query), self._fetch_schedules()),
                timeout=self._fetch_timeout_seconds,
            )
        except TimeoutError:
            return Result.fail(
                TransientError(
                    code=WORKFLOW_INDEX_SYNC_TIMEOUT_CODE,
                    message=(
                        f"Temporal Visibility sync timed out after "
                        f"{self._fetch_timeout_seconds:.1f}s."
                    ),
                    remediation_hint="Check Temporal Frontend latency and Visibility store health.",
                )
            )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        if sched_res.is_err:
            return Result.fail(sched_res.unwrap_err())

        executions, exec_truncated = exec_res.unwrap()
        schedules, sched_truncated = sched_res.unwrap()
        synced_at = self._clock().astimezone(UTC)

        upsert_exec_res = await self._writer.upsert_executions(executions, synced_at_utc=synced_at)
        if upsert_exec_res.is_err:
            return Result.fail(upsert_exec_res.unwrap_err())

        if sched_truncated:
            logger.error(
                "workflow_index_schedule_page_cap_reached",
                namespace=self._namespace,
                max_schedule_pages=self._max_schedule_pages,
                schedules_fetched=len(schedules),
            )
        snapshot_mode = (
            ScheduleSnapshotMode.UPSERT_ONLY
            if sched_truncated
            else ScheduleSnapshotMode.REPLACE_ALL
        )
        sync_sched_res = await self._writer.sync_schedules_snapshot(
            schedules,
            synced_at_utc=synced_at,
            mode=snapshot_mode,
        )
        if sync_sched_res.is_err:
            return Result.fail(sync_sched_res.unwrap_err())

        cursor_advanced_to: datetime | None = None
        if exec_truncated:
            logger.error(
                "workflow_index_execution_page_cap_reached",
                namespace=self._namespace,
                max_execution_pages=self._max_execution_pages,
                executions_fetched=len(executions),
            )
        else:
            advance_res = await self._writer.advance_visibility_cursor(
                namespace=self._namespace,
                leader_id=self._leader_id,
                cursor_utc=sync_started_at,
                updated_at_utc=self._clock().astimezone(UTC),
            )
            if advance_res.is_err:
                return Result.fail(advance_res.unwrap_err())
            cursor_advanced_to = sync_started_at

        return Result.ok(
            WorkflowIndexSyncStats(
                acquired_lease=True,
                executions_upserted=upsert_exec_res.unwrap(),
                schedules_synced=sync_sched_res.unwrap(),
                cursor_advanced_to_utc=cursor_advanced_to,
                executions_truncated=exec_truncated,
                schedules_truncated=sched_truncated,
            )
        )

    async def run_forever(self, shutdown_event: asyncio.Event) -> None:
        """Continuously sync Temporal executions & schedules until ``shutdown_event`` is set."""
        logger.info(
            "workflow_index_syncer_started",
            namespace=self._namespace,
            leader_id=self._leader_id,
            interval_seconds=self._sync_interval_seconds,
            overlap_seconds=self._overlap_seconds,
        )
        while not shutdown_event.is_set():
            res = await self.sync_once()
            if res.is_err:
                err = res.unwrap_err()
                logger.error(
                    "workflow_index_sync_tick_failed",
                    namespace=self._namespace,
                    leader_id=self._leader_id,
                    error_code=err.code,
                    error=scrub_string_value(err.message),
                )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    shutdown_event.wait(),
                    timeout=self._sync_interval_seconds,
                )


__all__ = [
    "DEFAULT_CLOCK_SKEW_OVERLAP_SECONDS",
    "DEFAULT_FETCH_TIMEOUT_SECONDS",
    "DEFAULT_LEADER_ID",
    "DEFAULT_LEADER_LEASE_SECONDS",
    "DEFAULT_MAX_EXECUTION_PAGES",
    "DEFAULT_MAX_SCHEDULE_PAGES",
    "DEFAULT_SYNC_INTERVAL_SECONDS",
    "DEFAULT_SYNC_PAGE_SIZE",
    "TemporalClientWorkflowIndexSource",
    "WorkflowIndexSourcePort",
    "WorkflowIndexSyncer",
    "build_incremental_visibility_query",
    "format_temporal_visibility_iso",
]
