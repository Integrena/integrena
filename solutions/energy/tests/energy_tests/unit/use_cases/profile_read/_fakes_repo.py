"""Typed in-memory repository fake implementing ProfileReadRepositoryPort (zero mocks)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timedelta

from energy.domain.models import (
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadCommandTerminalUpdate,
    ProfileReadCreateReceipt,
    ProfileReadDueChunk,
    ProfileReadErrorCode,
    ProfileReadValidationErrorCode,
)
from energy.domain.rules import compute_batch_terminal_status
from seedwork import ConflictError, DomainError, NotFoundError, OpsPage, Result


class InMemoryProfileReadRepo:
    """In-memory fake implementing ``ProfileReadRepositoryPort``."""

    def __init__(self) -> None:
        self.batches: dict[str, ProfileReadBatch] = {}
        self.commands: dict[str, ProfileReadCommand] = {}
        self._by_source_req: dict[tuple[str, str], str] = {}

    async def create_batch_idempotent(
        self,
        *,
        batch: ProfileReadBatch,
        commands: Sequence[ProfileReadCommand],
    ) -> Result[ProfileReadCreateReceipt, DomainError]:
        key = (batch.source_system, batch.request_id)
        existing_id = self._by_source_req.get(key)
        if existing_id is not None:
            existing = self.batches[existing_id]
            if existing.request_fingerprint_sha256 != batch.request_fingerprint_sha256:
                return Result.fail(
                    ConflictError(
                        code=ProfileReadValidationErrorCode.DUPLICATE_REQUEST_ID_CONFLICT.value,
                        message=f"requestId '{batch.request_id}' already exists with different payload.",
                        remediation_hint="Use a unique requestId for modified requests.",
                    )
                )
            return Result.ok(ProfileReadCreateReceipt(batch=existing, is_replay=True))
        self.batches[batch.id] = batch
        self._by_source_req[key] = batch.id
        for cmd in commands:
            self.commands[cmd.id] = cmd
        return Result.ok(ProfileReadCreateReceipt(batch=batch, is_replay=False))

    async def get_batch_by_id(self, batch_id: str) -> ProfileReadBatch | None:
        return self.batches.get(batch_id)

    async def list_batches(
        self,
        *,
        status: ProfileReadBatchStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ProfileReadBatch]:
        rows = [
            b
            for b in sorted(self.batches.values(), key=lambda x: x.created_at_utc, reverse=True)
            if status is None or b.status is status
        ]
        return OpsPage(items=tuple(rows[offset : offset + limit]), total_count=len(rows))

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[ProfileReadCommand, ...]:
        return tuple(self.commands[cid] for cid in command_ids if cid in self.commands)

    async def get_command_by_hes_job_id(
        self, *, hes_vendor: str, hes_job_id: str
    ) -> ProfileReadCommand | None:
        clean_vendor = hes_vendor.strip().lower()
        clean_job = hes_job_id.strip()
        for cmd in self.commands.values():
            if cmd.hes_vendor == clean_vendor and cmd.hes_job_id == clean_job:
                return cmd
        return None

    async def list_overdue_awaiting_commands(
        self, *, now_utc: datetime, limit: int = 250
    ) -> tuple[ProfileReadCommand, ...]:
        overdue: list[ProfileReadCommand] = []
        for cmd in self.commands.values():
            if cmd.status is not ProfileReadCommandStatus.AWAITING_HES_DATA:
                continue
            batch = self.batches.get(cmd.batch_id)
            if (
                batch is not None
                and batch.expiry_at_utc is not None
                and batch.expiry_at_utc <= now_utc
            ):
                overdue.append(cmd)
        overdue.sort(key=lambda c: c.id)
        return tuple(overdue[:limit])

    async def claim_due_chunk(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        lease_seconds: int,
        limit: int = 250,
    ) -> ProfileReadDueChunk:
        batch = self.batches.get(batch_id)
        if batch is None:
            return ProfileReadDueChunk((), (), None, False)
        for c in list(self.commands.values()):
            if (
                c.batch_id == batch_id
                and c.status is ProfileReadCommandStatus.DISPATCHING
                and c.dispatch_lease_expires_at_utc is not None
                and c.dispatch_lease_expires_at_utc <= now_utc
            ):
                self.commands[c.id] = replace(
                    c,
                    status=ProfileReadCommandStatus.RETRY_SCHEDULED,
                    next_attempt_at_utc=now_utc,
                    dispatch_lease_expires_at_utc=None,
                    updated_at_utc=now_utc,
                )

        expired_ids: list[str] = []
        claimed: list[ProfileReadCommand] = []
        expirable = {ProfileReadCommandStatus.PENDING, ProfileReadCommandStatus.RETRY_SCHEDULED}
        if batch.expiry_at_utc is not None and now_utc >= batch.expiry_at_utc:
            candidates = sorted(
                (
                    x
                    for x in self.commands.values()
                    if x.batch_id == batch_id and x.status in expirable
                ),
                key=lambda x: x.id,
            )
            for c in candidates[:limit]:
                self.commands[c.id] = replace(
                    c,
                    status=ProfileReadCommandStatus.EXPIRED,
                    next_attempt_at_utc=None,
                    dispatch_lease_expires_at_utc=None,
                    error_code=c.error_code or ProfileReadErrorCode.COMMAND_EXPIRED.value,
                    completed_at_utc=now_utc,
                    updated_at_utc=now_utc,
                )
                expired_ids.append(c.id)
        else:
            due = [
                x
                for x in self.commands.values()
                if x.batch_id == batch_id
                and x.status in expirable
                and x.next_attempt_at_utc is not None
                and x.next_attempt_at_utc <= now_utc
            ]
            due.sort(key=lambda x: (x.next_attempt_at_utc or now_utc, x.id))
            lease_until = now_utc + timedelta(seconds=max(5, lease_seconds))
            for c in due[:limit]:
                updated = replace(
                    c,
                    status=ProfileReadCommandStatus.DISPATCHING,
                    next_attempt_at_utc=None,
                    dispatch_lease_expires_at_utc=lease_until,
                    execution_started_at_utc=c.execution_started_at_utc or now_utc,
                    updated_at_utc=now_utc,
                )
                self.commands[c.id] = updated
                claimed.append(updated)
            if claimed and batch.status is ProfileReadBatchStatus.RECEIVED:
                self.batches[batch_id] = replace(batch, status=ProfileReadBatchStatus.PROCESSING)

        active_statuses = {
            ProfileReadCommandStatus.PENDING,
            ProfileReadCommandStatus.DISPATCHING,
            ProfileReadCommandStatus.RETRY_SCHEDULED,
        }
        non_terminal = [
            x
            for x in self.commands.values()
            if x.batch_id == batch_id and x.status in active_statuses
        ]
        wake_candidates = [
            ts
            for ts in (
                *(x.next_attempt_at_utc for x in non_terminal),
                *(x.dispatch_lease_expires_at_utc for x in non_terminal),
                batch.expiry_at_utc,
            )
            if ts is not None and ts > now_utc
        ]
        return ProfileReadDueChunk(
            expired_command_ids=tuple(expired_ids),
            claimed_commands=tuple(claimed),
            next_wake_utc=min(wake_candidates) if wake_candidates else None,
            has_unfinished_commands=bool(non_terminal),
        )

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
    ) -> Result[None, DomainError]:
        cmd = self.commands.get(command_id)
        if cmd is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message="missing"))
        self.commands[command_id] = replace(
            cmd,
            status=ProfileReadCommandStatus.RETRY_SCHEDULED,
            attempts_used=attempts_used,
            next_attempt_at_utc=next_attempt_at_utc,
            dispatch_lease_expires_at_utc=None,
            error_code=error_code,
            error_message=error_message,
            hes_vendor=hes_vendor,
            hes_connection_id=hes_connection_id,
            bronze_uri=bronze_uri,
            updated_at_utc=now_utc,
        )
        return Result.ok(None)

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
    ) -> Result[None, DomainError]:
        cmd = self.commands.get(command_id)
        if cmd is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message="missing"))
        self.commands[command_id] = replace(
            cmd,
            status=ProfileReadCommandStatus.AWAITING_HES_DATA,
            attempts_used=attempts_used,
            next_attempt_at_utc=None,
            dispatch_lease_expires_at_utc=None,
            hes_vendor=hes_vendor.strip().lower(),
            hes_connection_id=hes_connection_id,
            hes_job_id=hes_job_id.strip(),
            bronze_uri=bronze_uri,
            updated_at_utc=now_utc,
        )
        return Result.ok(None)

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
    ) -> Result[None, DomainError]:
        cmd = self.commands.get(command_id)
        if cmd is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message="missing"))
        self.commands[command_id] = replace(
            cmd,
            status=status,
            attempts_used=attempts_used,
            next_attempt_at_utc=None,
            dispatch_lease_expires_at_utc=None,
            records_published=records_published,
            delivery_ledger_id=delivery_ledger_id,
            status_delivery_ledger_id=status_delivery_ledger_id,
            bronze_uri=bronze_uri,
            hes_vendor=hes_vendor,
            hes_connection_id=hes_connection_id,
            error_code=error_code,
            error_message=error_message,
            completed_at_utc=now_utc,
            updated_at_utc=now_utc,
        )
        return Result.ok(None)

    async def finalize_batch(
        self, *, batch_id: str, now_utc: datetime
    ) -> Result[ProfileReadBatch, DomainError]:
        batch = self.batches.get(batch_id)
        if batch is None:
            return Result.fail(NotFoundError(code="NOT_FOUND", message="missing"))
        cmds = [c for c in self.commands.values() if c.batch_id == batch_id]
        counts = {s: sum(1 for c in cmds if c.status is s) for s in ProfileReadCommandStatus}
        awaiting = counts[ProfileReadCommandStatus.AWAITING_HES_DATA]
        in_flight = (
            counts[ProfileReadCommandStatus.PENDING]
            + counts[ProfileReadCommandStatus.DISPATCHING]
            + counts[ProfileReadCommandStatus.RETRY_SCHEDULED]
        )
        if awaiting > 0 or in_flight > 0:
            next_status = (
                ProfileReadBatchStatus.AWAITING_HES_DATA
                if awaiting > 0
                else ProfileReadBatchStatus.PROCESSING
            )
            completed_at: datetime | None = None
        else:
            next_status = compute_batch_terminal_status(
                total_devices=batch.total_devices,
                succeeded_count=counts[ProfileReadCommandStatus.SUCCESS],
                partial_count=counts[ProfileReadCommandStatus.PARTIAL_SUCCESS],
                no_data_count=counts[ProfileReadCommandStatus.NO_DATA],
                failed_count=counts[ProfileReadCommandStatus.FAILED],
                expired_count=counts[ProfileReadCommandStatus.EXPIRED],
            )
            completed_at = now_utc
        updated = replace(
            batch,
            status=next_status,
            succeeded_count=counts[ProfileReadCommandStatus.SUCCESS],
            partial_count=counts[ProfileReadCommandStatus.PARTIAL_SUCCESS],
            no_data_count=counts[ProfileReadCommandStatus.NO_DATA],
            failed_count=counts[ProfileReadCommandStatus.FAILED],
            expired_count=counts[ProfileReadCommandStatus.EXPIRED],
            completed_at_utc=completed_at,
        )
        self.batches[batch_id] = updated
        return Result.ok(updated)

    async def get_commands_and_batches_by_hes_job_ids(
        self, keys: Sequence[tuple[str, str]]
    ) -> tuple[Mapping[tuple[str, str], ProfileReadCommand], Mapping[str, ProfileReadBatch]]:
        cmds: dict[tuple[str, str], ProfileReadCommand] = {}
        batches: dict[str, ProfileReadBatch] = {}
        wanted = {(v.strip().lower(), j.strip()) for v, j in keys}
        for cmd in self.commands.values():
            if cmd.hes_vendor and cmd.hes_job_id:
                pair = (cmd.hes_vendor.lower(), cmd.hes_job_id)
                if pair in wanted:
                    cmds[pair] = cmd
                    if cmd.batch_id in self.batches:
                        batches[cmd.batch_id] = self.batches[cmd.batch_id]
        return (cmds, batches)

    async def mark_commands_terminal_batch(
        self,
        *,
        updates: Sequence[ProfileReadCommandTerminalUpdate],
        now_utc: datetime,
    ) -> Result[int, DomainError]:
        for upd in updates:
            await self.mark_command_terminal(
                command_id=upd.command_id,
                status=upd.status,
                attempts_used=upd.attempts_used,
                records_published=upd.records_published,
                delivery_ledger_id=upd.delivery_ledger_id,
                status_delivery_ledger_id=upd.status_delivery_ledger_id,
                bronze_uri=upd.bronze_uri,
                hes_vendor=upd.hes_vendor,
                hes_connection_id=upd.hes_connection_id,
                error_code=upd.error_code,
                error_message=upd.error_message,
                now_utc=now_utc,
            )
        return Result.ok(len(updates))

    async def finalize_batches_bulk(
        self, *, batch_ids: Sequence[str], now_utc: datetime
    ) -> Result[int, DomainError]:
        for bid in dict.fromkeys(batch_ids):
            await self.finalize_batch(batch_id=bid, now_utc=now_utc)
        return Result.ok(len(set(batch_ids)))
