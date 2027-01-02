"""Pure domain repository Protocols for Energy orders, AMI events, extractions, and commands."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol

from energy.domain.models.batch_manifest import BatchManifest, BatchStatus
from energy.domain.models.device_command import DeviceCommand, DeviceCommandStatus
from energy.domain.models.device_command_batch import DeviceCommandBatch
from energy.domain.models.disconnect_policy import DisconnectPolicy
from energy.domain.models.extraction import (
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.domain.models.meter_event import (
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.domain.models.service_order import ServiceOrder
from energy.domain.models.work_order import WorkOrder
from seedwork import DomainError, OpsPage, Result


class BatchManifestRepositoryPort(Protocol):
    """Port for zero-loss AMI BatchManifest persistence."""

    async def get_by_id(self, batch_id: str) -> BatchManifest | None: ...

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None: ...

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

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]: ...

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]: ...


class ServiceOrderRepositoryPort(Protocol):
    """Port for authoritative per-app canonical ServiceOrder persistence."""

    async def get_by_id(self, order_id: str) -> ServiceOrder | None: ...

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServiceOrder | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[ServiceOrder]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServiceOrder]: ...

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...


class WorkOrderRepositoryPort(Protocol):
    """Port for authoritative per-app canonical WorkOrder persistence."""

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None: ...

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> WorkOrder | None: ...

    async def list_by_group(self, group_id: str) -> Sequence[WorkOrder]: ...

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[WorkOrder]: ...

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]: ...

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]: ...


class MeterEventRepositoryPort(Protocol):
    """Port for high-throughput canonical MeterEvent upserts and two-phase lease escalation sweeps."""

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None: ...

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]: ...

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]: ...

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]: ...

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]: ...

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]: ...

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]: ...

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
    ) -> OpsPage[MeterEvent]: ...


class ExtractionJobRepositoryPort(Protocol):
    """Port for multi-HES MDM scatter-gather ExtractionJob and ExtractionSlice tracking."""

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]: ...

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None: ...

    async def get_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None: ...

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
    ) -> OpsPage[ExtractionJob]: ...

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None: ...

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]: ...

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None: ...

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]: ...

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]: ...

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]: ...

    async def reconcile_job_from_slices(
        self,
        *,
        job_id: str,
        updated_at_utc: datetime,
    ) -> Result[tuple[ExtractionJob, tuple[ExtractionSlice, ...]], DomainError]: ...


class DisconnectPolicyRepositoryPort(Protocol):
    """Repository port for DB-configurable Disconnect Policies."""

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None: ...

    async def save_policy(
        self, policy: DisconnectPolicy
    ) -> Result[DisconnectPolicy, DomainError]: ...


class DeviceCommandRepositoryPort(Protocol):
    """Repository port for durable multi-meter DeviceCommandBatch & DeviceCommand execution."""

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None: ...

    async def get_batches_by_ids(
        self, batch_ids: Sequence[str]
    ) -> tuple[DeviceCommandBatch, ...]: ...

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None: ...

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None: ...

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]: ...

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]: ...

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]: ...

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None: ...

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[DeviceCommand, ...]: ...

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None: ...

    async def get_commands_and_batches_by_lookup_keys(
        self,
        *,
        command_ids: Sequence[str] = (),
        hes_keys: Sequence[tuple[str, str]] = (),
    ) -> tuple[
        dict[str, DeviceCommand],
        dict[tuple[str, str], DeviceCommand],
        dict[str, DeviceCommandBatch],
    ]: ...

    async def try_finalize_batch_if_all_terminal(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        cancelled: bool = False,
    ) -> Result[DeviceCommandBatch | None, DomainError]: ...

    async def list_commands_by_batch(
        self,
        batch_id: str,
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_commands_by_batch_and_accounts(
        self,
        batch_id: str,
        account_numbers: Sequence[str],
    ) -> tuple[DeviceCommand, ...]: ...

    async def count_commands_by_status(
        self, batch_id: str
    ) -> Mapping[DeviceCommandStatus, int]: ...

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]: ...
