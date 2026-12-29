"""Unit tests for SyncRunLifecycleHelper run-ID isolation across same-second schedule triggers."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    PlatformConnectionCategory,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from energy.use_cases.master_data_sync.connection_sync_activities.run_lifecycle import (
    SyncRunLifecycle,
)
from seedwork import DomainError, Result

_NOW = datetime(2026, 12, 29, 15, 35, 11, tzinfo=UTC)


class _InMemorySyncRunRepo:
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_same_second_schedule_triggers_allocate_distinct_sync_runs() -> None:
    repo = _InMemorySyncRunRepo()
    helper = SyncRunLifecycle(sync_run_repo=cast("SyncRunRepositoryPort", repo), clock=lambda: _NOW)
    conn = ConnectionSpec.create(
        slug="sap-isu",
        name="SAP IS-U",
        category=PlatformConnectionCategory.GENERIC,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.example.local",
    ).unwrap()
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="ServiceOrders",
        canonical_entity_type="SERVICE_ORDER",
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
    ).unwrap()

    shared_wf_id = f"sync:{conn.id}:{entity.id}-2026-12-29T15:35:11Z"
    run1 = await helper.start_running_sync_run(
        sync_run_id=None,
        wf_id=shared_wf_id,
        wf_run_id="run-uuid-first",
        connection=conn,
        entity=entity,
        trigger_type=SyncTriggerType.SCHEDULED.value,
        correlation_id="corr-1",
        effective_strategy=SyncStrategy.INCREMENTAL,
        now_utc=_NOW,
    )
    completed1 = run1.mark_completed(
        records_fetched=0,
        records_synced=0,
        records_failed=0,
        completed_at_utc=_NOW,
    )
    await repo.save_run(completed1)

    run2 = await helper.start_running_sync_run(
        sync_run_id=None,
        wf_id=shared_wf_id,
        wf_run_id="run-uuid-second",
        connection=conn,
        entity=entity,
        trigger_type=SyncTriggerType.SCHEDULED.value,
        correlation_id="corr-2",
        effective_strategy=SyncStrategy.INCREMENTAL,
        now_utc=_NOW,
    )

    assert run2.id != run1.id
    assert run2.status is SyncRunStatus.RUNNING
    assert repo.runs[run1.id].status is SyncRunStatus.COMPLETED
