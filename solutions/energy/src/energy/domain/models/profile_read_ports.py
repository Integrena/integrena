"""Persistence port contracts for HES On-Demand Profile Read control-plane tables."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from energy.domain.models.profile_read import (
    CanonicalProfileCapture,
    ProfileReadBatch,
    ProfileReadCommand,
)
from energy.domain.models.profile_read_enums import (
    ProfileCommandDestination,
    ProfileReadBatchStatus,
    ProfileReadCommandStatus,
)
from seedwork import DomainError, JsonDict, OpsPage, Result


@dataclass(frozen=True)
class ProfileReadCreateReceipt:
    """Outcome of atomic idempotent batch acceptance (new insert vs identical-fingerprint replay)."""

    batch: ProfileReadBatch
    is_replay: bool


@dataclass(frozen=True)
class ProfileReadDueChunk:
    """Due commands claimed under a lease plus newly expired IDs and next wake timestamp."""

    expired_command_ids: tuple[str, ...]
    claimed_commands: tuple[ProfileReadCommand, ...]
    next_wake_utc: datetime | None
    has_unfinished_commands: bool


@dataclass(frozen=True, slots=True)
class ProfileReadCommandTerminalUpdate:
    """Single item in a zero-N+1 bulk terminal command update for Kafka DIRECT_INGEST batches."""

    command_id: str
    status: ProfileReadCommandStatus
    attempts_used: int
    records_published: int
    delivery_ledger_id: str | None
    status_delivery_ledger_id: str | None
    bronze_uri: str | None
    hes_vendor: str | None
    hes_connection_id: str | None
    error_code: str | None
    error_message: str | None


class ProfileReadRepositoryPort(Protocol):
    """PostgreSQL 16 control-plane persistence port for ``profile_read_batches`` & ``commands``."""

    async def create_batch_idempotent(
        self,
        *,
        batch: ProfileReadBatch,
        commands: Sequence[ProfileReadCommand],
    ) -> Result[ProfileReadCreateReceipt, DomainError]: ...

    async def get_batch_by_id(self, batch_id: str) -> ProfileReadBatch | None: ...

    async def list_batches(
        self,
        *,
        status: ProfileReadBatchStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ProfileReadBatch]: ...

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[ProfileReadCommand, ...]: ...

    async def get_command_by_hes_job_id(
        self, *, hes_vendor: str, hes_job_id: str
    ) -> ProfileReadCommand | None: ...

    async def get_commands_and_batches_by_hes_job_ids(
        self, keys: Sequence[tuple[str, str]]
    ) -> tuple[Mapping[tuple[str, str], ProfileReadCommand], Mapping[str, ProfileReadBatch]]: ...

    async def list_overdue_awaiting_commands(
        self, *, now_utc: datetime, limit: int = 250
    ) -> tuple[ProfileReadCommand, ...]: ...

    async def claim_due_chunk(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        lease_seconds: int,
        limit: int = 250,
    ) -> ProfileReadDueChunk: ...

    async def mark_command_retry(
        self,
        *,
        command_id: str,
        attempts_used: int,
        next_attempt_at_utc: datetime,
        error_code: str,
        error_message: str,
        hes_vendor: str | None = None,
        hes_connection_id: str | None = None,
        bronze_uri: str | None = None,
        now_utc: datetime,
    ) -> Result[None, DomainError]: ...

    async def mark_command_awaiting_hes_data(
        self,
        *,
        command_id: str,
        attempts_used: int,
        hes_vendor: str,
        hes_connection_id: str | None,
        hes_job_id: str,
        bronze_uri: str | None = None,
        now_utc: datetime,
    ) -> Result[None, DomainError]: ...

    async def mark_command_terminal(
        self,
        *,
        command_id: str,
        status: ProfileReadCommandStatus,
        attempts_used: int,
        records_published: int,
        delivery_ledger_id: str | None,
        status_delivery_ledger_id: str | None,
        bronze_uri: str | None,
        hes_vendor: str | None,
        hes_connection_id: str | None,
        error_code: str | None,
        error_message: str | None,
        now_utc: datetime,
    ) -> Result[None, DomainError]: ...

    async def mark_commands_terminal_batch(
        self,
        *,
        updates: Sequence[ProfileReadCommandTerminalUpdate],
        now_utc: datetime,
    ) -> Result[int, DomainError]: ...

    async def finalize_batch(
        self, *, batch_id: str, now_utc: datetime
    ) -> Result[ProfileReadBatch, DomainError]: ...

    async def finalize_batches_bulk(
        self, *, batch_ids: Sequence[str], now_utc: datetime
    ) -> Result[int, DomainError]: ...


class HesProfileReadOutcomeKind(StrEnum):
    """Discriminates synchronous data return (200) vs async dispatch acceptance (202)."""

    SYNC_DATA = "SYNC_DATA"
    ASYNC_ACCEPTED = "ASYNC_ACCEPTED"


@dataclass(frozen=True)
class HesProfileReadResult:
    """Raw bytes (for Bronze WORM) + either sync canonical captures or async HES job ID."""

    raw_bytes: bytes
    captures: tuple[CanonicalProfileCapture, ...]
    is_partial: bool = False
    outcome_kind: HesProfileReadOutcomeKind = HesProfileReadOutcomeKind.SYNC_DATA
    hes_job_id: str | None = None
    http_status_code: int = 200
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None


class HesProfileReaderPort(Protocol):
    """OCP Strategy Port implemented per HES vendor (ZONOS, Landis+Gyr, Itron, Siemens)."""

    @property
    def vendor_key(self) -> str: ...

    async def read_profile(
        self,
        *,
        base_url: str,
        destination: ProfileCommandDestination,
        hes_device_id: str,
        profile_obis_canonical: str,
        start_utc: datetime | None,
        end_utc: datetime | None,
        timeout_seconds: float,
        auth_headers: Mapping[str, str] | None,
        sentinel_canonical_codes: frozenset[str],
        include_vendor_diagnostic_registers: bool,
    ) -> Result[HesProfileReadResult, DomainError]: ...


class HesProfilePayloadMapperPort(Protocol):
    """OCP Strategy Port mapping raw vendor HES profile envelopes to canonical captures."""

    @property
    def vendor_key(self) -> str: ...

    def map_envelopes(
        self,
        envelopes: Sequence[JsonDict],
        *,
        start_utc: datetime | None,
        end_utc: datetime | None,
        sentinel_canonical_codes: frozenset[str],
        include_vendor_diagnostic_registers: bool,
    ) -> Result[tuple[CanonicalProfileCapture, ...], DomainError]: ...


__all__ = [
    "HesProfilePayloadMapperPort",
    "HesProfileReadOutcomeKind",
    "HesProfileReadResult",
    "HesProfileReaderPort",
    "ProfileReadCommandTerminalUpdate",
    "ProfileReadCreateReceipt",
    "ProfileReadDueChunk",
    "ProfileReadRepositoryPort",
]
