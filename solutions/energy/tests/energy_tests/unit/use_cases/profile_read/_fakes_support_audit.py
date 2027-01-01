"""Typed in-memory audit fakes & batch builders for Step-1 Support payload audit tests."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy.domain.models import (
    MeterHesBinding,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadName,
    ProfileReadPriority,
)
from seedwork import ConnectionProtocol, DomainError, Result

from ._fakes import T0_UTC


class RecordingRawEventRepo:
    """Minimal in-memory RawEventAuditRepositoryPort recorder."""

    def __init__(self) -> None:
        self.saved: list[RawEventAudit] = []

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.saved.append(event)
        return Result.ok(event)


@dataclass(frozen=True)
class ClaimReceipt:
    entry: DeliveryLedgerEntry


class RecordingDeliveryLedgerRepo:
    """Minimal in-memory DeliveryLedgerRepositoryPort recorder."""

    def __init__(self) -> None:
        self.delivered: list[DeliveryLedgerEntry] = []
        self.claimed: list[DeliveryLedgerEntry] = []
        self.finalized: list[DeliveryLedgerEntry] = []

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[dict[str, str], DomainError]:
        self.delivered.extend(entries)
        return Result.ok({e.idempotency_key: e.id for e in entries})

    async def claim_in_flight(
        self, entry: DeliveryLedgerEntry, *, now_utc: datetime
    ) -> Result[ClaimReceipt, DomainError]:
        _ = now_utc
        self.claimed.append(entry)
        return Result.ok(ClaimReceipt(entry=entry))

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        self.finalized.append(entry)
        return Result.ok(entry)


def build_step1_batch_pair() -> tuple[ProfileReadBatch, ProfileReadCommand, MeterHesBinding]:
    """Build a minimal ProfileReadBatch + Command + MeterHesBinding fixture."""
    batch = ProfileReadBatch(
        id="ig_prb_s1",
        source_system="ORACLE_MDMS",
        request_id="REQ-S1-001",
        request_fingerprint_sha256="a" * 64,
        key_reference=None,
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        profile_obis="1.0.99.2.0.255",
        command_to=ProfileCommandDestination.HESDB,
        priority=ProfileReadPriority.NORMAL,
        start_date_utc=T0_UTC - timedelta(days=1),
        end_date_utc=T0_UTC,
        expiry_at_utc=T0_UTC + timedelta(hours=1),
        retry_count_limit=0,
        retry_interval_seconds=60,
        total_devices=1,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.PROCESSING,
        temporal_workflow_id="profile-read:ig_prb_s1",
        raw_event_id="ig_raw_mdm_1",
        ack_timestamp_utc=T0_UTC,
        created_at_utc=T0_UTC,
        completed_at_utc=None,
        trace_id="ig_trc_s1_trace",
    )
    command = ProfileReadCommand(
        id="ig_prc_s1",
        batch_id=batch.id,
        device_id="MTR-1001",
        tracking_id="TRK-S1-1",
        status=ProfileReadCommandStatus.PENDING,
        attempts_used=0,
        next_attempt_at_utc=T0_UTC,
        dispatch_lease_expires_at_utc=None,
        hes_vendor=None,
        hes_connection_id=None,
        bronze_uri=None,
        delivery_ledger_id=None,
        status_delivery_ledger_id=None,
        records_published=0,
        error_code=None,
        error_message=None,
        execution_started_at_utc=None,
        completed_at_utc=None,
        updated_at_utc=T0_UTC,
    )
    binding = MeterHesBinding.create(
        meter_serial="MTR-1001",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-primary",
        hes_device_id="ZONOS-MTR-1001",
        protocol=ConnectionProtocol.REST,
    ).unwrap()
    return batch, command, binding
