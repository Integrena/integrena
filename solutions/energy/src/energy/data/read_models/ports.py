"""Energy vertical read-model ports and boundary DTOs (zero HTTP/FastAPI imports)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from energy.data.read_models.snapshots import (
    DataExplorerEntityKey,
    LineageDbSnapshot,
    RecordDetailSnapshot,
)
from energy.domain.models import (
    BatchManifest,
    BatchStatus,
    DeviceCommandBatch,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    OpsHealthMetricsSnapshot,
)
from seedwork import DomainError, OpsPage, Result


@dataclass(frozen=True)
class QuarantineRowDto:
    """Single quarantined interval row enriched with canonical plain-English remediation hint."""

    meter_serial: str
    reason_code: str
    remediation_hint: str
    interval_start_utc: str | None = None
    obis_code: str | None = None
    raw_value: str | None = None
    detail: str | None = None
    raw_byte_offset: int | None = None
    raw_byte_length: int | None = None


@dataclass(frozen=True)
class QuarantinePageResultDto:
    """Paginated Quarantine Workbench response."""

    batch_id: str
    total_count: int
    rows: tuple[QuarantineRowDto, ...]


class QuarantineQueryPort(Protocol):
    """Read-only port reading Quarantine Parquet rows with bounded pagination."""

    async def query_quarantine_rows(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        reason_code: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Result[QuarantinePageResultDto, DomainError]: ...


class EnergyOpsStorePort(Protocol):
    """Energy vertical PostgreSQL operational read-model port."""

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot: ...

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]: ...

    async def get_batch_by_id(self, batch_id: str) -> BatchManifest | None: ...

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]: ...

    async def list_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ExtractionJob]: ...

    async def get_extraction_job_by_id(self, job_id: str) -> ExtractionJob | None: ...

    async def get_extraction_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None: ...

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None: ...

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | str | None = None,
        severity: MeterEventSeverity | str | None = None,
        status: MeterEventStatus | str | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]: ...

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]: ...

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot: ...

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None: ...


__all__ = [
    "DataExplorerEntityKey",
    "EnergyOpsStorePort",
    "LineageDbSnapshot",
    "QuarantinePageResultDto",
    "QuarantineQueryPort",
    "QuarantineRowDto",
    "RecordDetailSnapshot",
]
