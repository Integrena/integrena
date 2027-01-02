"""Zero-monkeypatch unit tests for run_db_* helpers and ops DatabaseProvider repositories."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider, run_db_read, run_db_write_result
from energy.data.repositories import (
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
)
from energy.domain.models import (
    DeliveryMode,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterLifecycleStatus,
)
from seedwork import ConflictError, DomainError, Result

from ..use_cases.workflows._fakes import (
    InMemoryExtractionJobRepo,
    InMemoryMeterAssetRepo,
    InMemoryMeterEventRepo,
)
from ._db_provider_stubs import StubSessionProvider

_NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_read_delegates_without_mutating_transaction() -> None:
    stub = StubSessionProvider()
    provider = cast("DatabaseProvider", stub)

    async def _query(_session: AsyncSession) -> str:
        return "ok"

    assert await run_db_read(provider, _query) == "ok"
    assert len(stub.sessions) == 1
    assert stub.sessions[0].committed is False
    assert stub.sessions[0].rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_commits_on_ok() -> None:
    stub = StubSessionProvider()
    provider = cast("DatabaseProvider", stub)

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.ok(42)

    res = await run_db_write_result(provider, _write)
    assert res.is_ok and res.unwrap() == 42
    assert stub.sessions[0].committed is True
    assert stub.sessions[0].rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_on_err() -> None:
    stub = StubSessionProvider()
    provider = cast("DatabaseProvider", stub)

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.fail(
            ConflictError(code="CONFLICT", message="duplicate", remediation_hint="retry")
        )

    res = await run_db_write_result(provider, _write)
    assert res.is_err
    assert stub.sessions[0].committed is False
    assert stub.sessions[0].rolled_back is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_on_exception() -> None:
    stub = StubSessionProvider()
    provider = cast("DatabaseProvider", stub)

    async def _boom(_session: AsyncSession) -> Result[int, DomainError]:
        raise RuntimeError("db lost")

    with pytest.raises(RuntimeError, match="db lost"):
        await run_db_write_result(provider, _boom)

    assert stub.sessions[0].committed is False
    assert stub.sessions[0].rolled_back is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_asset_provider_repository_delegates_operations() -> None:
    backing = InMemoryMeterAssetRepo()
    stub = StubSessionProvider()
    repo = DatabaseProviderMeterAssetRepository(
        cast("DatabaseProvider", stub), repo_factory=lambda _s: backing
    )
    asset = MeterAsset.create(
        meter_serial="MTR-DP-1",
        iana_timezone="UTC",
        effective_from_utc=_NOW,
        multiplier=Decimal("1"),
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        group_id="ig_grp_m1",
        source_connection_id="conn_sap",
        external_entity_id="SAP-M-1",
        is_primary=True,
        updated_at_utc=_NOW,
    ).unwrap()

    assert (await repo.upsert_scd2(asset)).is_ok
    assert await repo.get_current_by_serial("MTR-DP-1") == asset
    assert await repo.get_current_by_serials(["MTR-DP-1"]) == {"MTR-DP-1": asset}
    assert await repo.get_effective_at("MTR-DP-1", _NOW) == asset
    assert (
        await repo.get_by_connection_external(
            connection_id="conn_sap", external_entity_id="SAP-M-1"
        )
        == asset
    )
    assert len(await repo.list_by_group("ig_grp_m1")) == 1
    assert len(await repo.list_primary_page(limit=10)) == 1
    assert len(await repo.list_vee_snapshots_by_serials(["MTR-DP-1"])) == 1
    assert "MTR-DP-1" in await repo.get_current_topology_by_serials(["MTR-DP-1"])
    assert (
        await repo.reassign_group(
            from_group_id="ig_grp_m1", to_group_id="ig_grp_m2", updated_at_utc=_NOW
        )
    ).unwrap() == 1
    assert (await repo.tombstone_by_group(group_id="ig_grp_m2", updated_at_utc=_NOW)).unwrap() == 1
    assert stub.sessions[0].committed is True
    assert stub.sessions[1].committed is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_event_provider_repository_delegates_operations() -> None:
    backing = InMemoryMeterEventRepo()
    stub = StubSessionProvider()
    repo = DatabaseProviderMeterEventRepository(
        cast("DatabaseProvider", stub), repo_factory=lambda _s: backing
    )
    event = MeterEvent.create(
        external_event_id="EV-DP-1",
        meter_serial="MTR-EV-1",
        hes_vendor="itron",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        event_type_code="LAST_GASP",
        detected_at_utc=_NOW - timedelta(minutes=10),
    ).unwrap()

    assert (await repo.bulk_upsert([event])).is_ok
    assert await repo.get_by_external_id("EV-DP-1") is not None
    assert "MTR-EV-1" in await repo.list_open_event_meter_serials(
        ["MTR-EV-1"], event_category=MeterEventCategory.OUTAGE
    )
    claimed = (
        await repo.claim_overdue_open_events(
            older_than_utc=_NOW,
            escalation_workflow_id="wf-esc-1",
            now_utc=_NOW,
            lease_expires_at_utc=_NOW + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=10,
        )
    ).unwrap()
    assert len(claimed) == 1
    assert (
        await repo.release_escalation_claim(
            event_ids=[claimed[0].id], escalation_workflow_id="wf-esc-1"
        )
    ).unwrap() == 1
    assert (await repo.mark_resolved(external_event_id="EV-DP-1", resolved_at_utc=_NOW)).is_ok
    assert stub.sessions[0].committed is True
    assert stub.sessions[1].committed is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_extraction_job_provider_repository_delegates_operations() -> None:
    backing = InMemoryExtractionJobRepo()
    stub = StubSessionProvider()
    repo = DatabaseProviderExtractionJobRepository(
        cast("DatabaseProvider", stub), repo_factory=lambda _s: backing
    )
    job = ExtractionJob(
        id="ig_ej_dp_1",
        correlation_id="corr-dp-1",
        temporal_workflow_id="wf-ext-dp-1",
        requested_by_system="oracle_mdm",
        range_start_utc=_NOW - timedelta(hours=1),
        range_end_utc=_NOW,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=_NOW,
    )
    slc = ExtractionSlice(
        id="ig_es_dp_1",
        job_id=job.id,
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        slice_start_utc=_NOW - timedelta(hours=1),
        slice_end_utc=_NOW,
        meter_count=1,
        status=ExtractionSliceStatus.PENDING,
    )

    assert (await repo.save_job(job)).is_ok
    assert await repo.get_job_by_id(job.id) == job
    assert await repo.get_job_by_correlation_id("corr-dp-1") == job
    assert (await repo.save_slices([slc])).is_ok
    assert len(await repo.list_slices_by_job_id(job.id)) == 1
    assert await repo.get_slice_by_id(slc.id) == slc
    assert (
        await repo.update_slice_status(
            slice_id=slc.id, status=ExtractionSliceStatus.DELIVERED, updated_at_utc=_NOW
        )
    ).is_ok
    assert not await repo.find_open_slices_for_window(
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        window_start_utc=_NOW - timedelta(hours=2),
        window_end_utc=_NOW + timedelta(hours=1),
    )
    reconciled = await repo.reconcile_job_from_slices(job_id=job.id, updated_at_utc=_NOW)
    assert reconciled.is_ok
    reconciled_job, reconciled_slices = reconciled.unwrap()
    assert reconciled_job.status is ExtractionJobStatus.COMPLETED
    assert reconciled_job.completed_slices == 1
    assert len(reconciled_slices) == 1
