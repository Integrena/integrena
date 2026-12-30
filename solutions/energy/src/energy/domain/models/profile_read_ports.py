"""Persistence port contracts for HES On-Demand Profile Read control-plane tables."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from energy.domain.models.profile_read import ProfileReadBatch, ProfileReadCommand
from energy.domain.models.profile_read_enums import (
    ProfileReadBatchStatus,
    ProfileReadCommandStatus,
)
from seedwork import DomainError, OpsPage, Result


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

    async def finalize_batch(
        self, *, batch_id: str, now_utc: datetime
    ) -> Result[ProfileReadBatch, DomainError]: ...


__all__ = [
    "ProfileReadCreateReceipt",
    "ProfileReadDueChunk",
    "ProfileReadRepositoryPort",
]
