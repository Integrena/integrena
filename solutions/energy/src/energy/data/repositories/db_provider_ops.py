"""DatabaseProvider repository adapters for MeterEvent and ExtractionJob entities."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.extraction_job_repository import (
    SqlAlchemyExtractionJobRepository,
)
from energy.data.repositories.meter_event_repository import SqlAlchemyMeterEventRepository
from energy.domain.models import (
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterEventSeverity,
    MeterEventStatus,
)
from seedwork import DomainError, OpsPage, Result


class DatabaseProviderMeterEventRepository(MeterEventRepositoryPort):
    """Session-per-operation MeterEventRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], MeterEventRepositoryPort] = (
            SqlAlchemyMeterEventRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_by_external_id(external_event_id)
        )

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).bulk_upsert(records))

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).claim_overdue_open_events(
                older_than_utc=older_than_utc,
                escalation_workflow_id=escalation_workflow_id,
                now_utc=now_utc,
                lease_expires_at_utc=lease_expires_at_utc,
                event_category=event_category,
                limit=limit,
            ),
        )

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).confirm_escalated(
                event_ids=event_ids,
                escalation_workflow_id=escalation_workflow_id,
                escalated_at_utc=escalated_at_utc,
            ),
        )

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).release_escalation_claim(
                event_ids=event_ids,
                escalation_workflow_id=escalation_workflow_id,
            ),
        )

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).mark_resolved(
                external_event_id=external_event_id,
                resolved_at_utc=resolved_at_utc,
            ),
        )

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).list_open_event_meter_serials(
                meter_serials, event_category=event_category
            ),
        )

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | None = None,
        severity: MeterEventSeverity | None = None,
        status: MeterEventStatus | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]:
        async with self._db.read_only_snapshot_session() as session:
            return await self._repo(session).list_meter_events(
                query=query,
                event_category=event_category,
                severity=severity,
                status=status,
                hes_vendor=hes_vendor,
                feeder_id=feeder_id,
                transformer_id=transformer_id,
                meter_serial=meter_serial,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )


class DatabaseProviderExtractionJobRepository(ExtractionJobRepositoryPort):
    """Session-per-operation ExtractionJobRepositoryPort backed by DatabaseProvider."""

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        repo_factory: Callable[[AsyncSession], ExtractionJobRepositoryPort] = (
            SqlAlchemyExtractionJobRepository
        ),
    ) -> None:
        self._db = db_provider
        self._repo = repo_factory

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).save_job(job))

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_job_by_id(job_id))

    async def get_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None:
        async with self._db.read_only_snapshot_session() as session:
            return await self._repo(session).get_job_with_slices(job_id)

    async def list_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ExtractionJob]:
        async with self._db.read_only_snapshot_session() as session:
            return await self._repo(session).list_jobs(
                status=status,
                requested_by_system=requested_by_system,
                hes_vendor=hes_vendor,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None:
        return await run_db_read(
            self._db, lambda s: self._repo(s).get_job_by_correlation_id(correlation_id)
        )

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]:
        return await run_db_read(self._db, lambda s: self._repo(s).list_slices_by_job_id(job_id))

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        return await run_db_read(self._db, lambda s: self._repo(s).get_slice_by_id(slice_id))

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]:
        return await run_db_write_result(self._db, lambda s: self._repo(s).save_slices(slices))

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).update_slice_status(
                slice_id=slice_id,
                status=status,
                batch_manifest_id=batch_manifest_id,
                error_code=error_code,
                error_detail=error_detail,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]:
        return await run_db_read(
            self._db,
            lambda s: self._repo(s).find_open_slices_for_window(
                hes_vendor=hes_vendor,
                hes_endpoint_key=hes_endpoint_key,
                window_start_utc=window_start_utc,
                window_end_utc=window_end_utc,
                limit=limit,
            ),
        )

    async def reconcile_job_from_slices(
        self,
        *,
        job_id: str,
        updated_at_utc: datetime,
    ) -> Result[tuple[ExtractionJob, tuple[ExtractionSlice, ...]], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: self._repo(s).reconcile_job_from_slices(
                job_id=job_id,
                updated_at_utc=updated_at_utc,
            ),
        )


__all__ = [
    "DatabaseProviderExtractionJobRepository",
    "DatabaseProviderMeterEventRepository",
]
