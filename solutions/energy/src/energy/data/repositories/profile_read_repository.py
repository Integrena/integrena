"""SQLAlchemy Data Mapper repository for HES On-Demand Profile Read control-plane tables."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy.data.repositories._profile_read_batch import (
    finalize_batches_bulk_in_session,
    get_commands_and_batches_by_hes_job_ids_in_session,
    list_profile_read_batches_in_session,
    mark_commands_terminal_batch_in_session,
)
from energy.data.repositories._profile_read_claim import (
    claim_due_profile_read_chunk,
    finalize_profile_read_batch_in_session,
    list_overdue_awaiting_commands_in_session,
)
from energy.data.repositories._profile_read_mapper import (
    profile_read_batch_to_domain,
    profile_read_batch_to_record,
    profile_read_command_to_domain,
    profile_read_command_values,
)
from energy.data.tables import ProfileReadBatchRecord, ProfileReadCommandRecord
from energy.domain.models import (
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadCommandTerminalUpdate,
    ProfileReadCreateReceipt,
    ProfileReadDueChunk,
    ProfileReadRepositoryPort,
    ProfileReadValidationErrorCode,
)
from security import scrub_string_value
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    OpsPage,
    Result,
    ValidationError,
    chunk_sequence,
)

_BULK_INSERT_CHUNK_SIZE = 1000


class SqlAlchemyProfileReadRepository(ProfileReadRepositoryPort):
    """Session-scoped PostgreSQL 16 repository for ``profile_read_batches`` & ``commands``."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _find_batch_by_source_request(
        self, *, source_system: str, request_id: str
    ) -> ProfileReadBatchRecord | None:
        return (
            await self._session.execute(
                select(ProfileReadBatchRecord).where(
                    ProfileReadBatchRecord.source_system == source_system,
                    ProfileReadBatchRecord.request_id == request_id,
                )
            )
        ).scalar_one_or_none()

    async def create_batch_idempotent(
        self,
        *,
        batch: ProfileReadBatch,
        commands: Sequence[ProfileReadCommand],
    ) -> Result[ProfileReadCreateReceipt, DomainError]:
        existing = await self._find_batch_by_source_request(
            source_system=batch.source_system,
            request_id=batch.request_id,
        )
        if existing is not None:
            return self._resolve_existing_batch(existing, batch.request_fingerprint_sha256)

        try:
            async with self._session.begin_nested(), intercept_db_errors():
                batch_row = profile_read_batch_to_record(batch)
                self._session.add(batch_row)
                await self._session.flush()
                for slice_cmds in chunk_sequence(commands, size=_BULK_INSERT_CHUNK_SIZE):
                    values = [profile_read_command_values(cmd) for cmd in slice_cmds]
                    await self._session.execute(pg_insert(ProfileReadCommandRecord).values(values))
                await self._session.flush()
                return Result.ok(
                    ProfileReadCreateReceipt(
                        batch=profile_read_batch_to_domain(batch_row),
                        is_replay=False,
                    )
                )
        except DuplicateEntityError:
            concurrent = await self._find_batch_by_source_request(
                source_system=batch.source_system,
                request_id=batch.request_id,
            )
            if concurrent is not None:
                return self._resolve_existing_batch(concurrent, batch.request_fingerprint_sha256)
            return Result.fail(
                ConflictError(
                    code=ProfileReadValidationErrorCode.DUPLICATE_REQUEST_ID_CONFLICT.value,
                    message=f"Duplicate requestId '{batch.request_id}' conflicted concurrently.",
                    remediation_hint="Use a unique requestId or retry with the identical payload.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_REQUEST_BODY.value,
                    message=(
                        "Profile read batch violated database constraints: "
                        f"{scrub_string_value(str(exc))}"
                    ),
                    remediation_hint="Verify request fields and trackingId uniqueness.",
                )
            )

    def _resolve_existing_batch(
        self,
        existing: ProfileReadBatchRecord,
        incoming_fingerprint: str,
    ) -> Result[ProfileReadCreateReceipt, DomainError]:
        if existing.request_fingerprint_sha256 != incoming_fingerprint:
            return Result.fail(
                ConflictError(
                    code=ProfileReadValidationErrorCode.DUPLICATE_REQUEST_ID_CONFLICT.value,
                    message=f"requestId '{existing.request_id}' already exists with a different payload.",
                    remediation_hint="Use a new requestId for modified request parameters.",
                )
            )
        return Result.ok(
            ProfileReadCreateReceipt(batch=profile_read_batch_to_domain(existing), is_replay=True)
        )

    async def get_batch_by_id(self, batch_id: str) -> ProfileReadBatch | None:
        clean = batch_id.strip()
        if not clean:
            return None
        row = (
            await self._session.execute(
                select(ProfileReadBatchRecord).where(ProfileReadBatchRecord.id == clean)
            )
        ).scalar_one_or_none()
        return profile_read_batch_to_domain(row) if row is not None else None

    async def list_batches(
        self,
        *,
        status: ProfileReadBatchStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ProfileReadBatch]:
        return await list_profile_read_batches_in_session(
            self._session, status=status, limit=limit, offset=offset
        )

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[ProfileReadCommand, ...]:
        if not command_ids:
            return ()
        stmt = select(ProfileReadCommandRecord).where(
            ProfileReadCommandRecord.id.in_(list(command_ids))
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        by_id = {row.id: profile_read_command_to_domain(row) for row in rows}
        return tuple(by_id[cid] for cid in command_ids if cid in by_id)

    async def get_command_by_hes_job_id(
        self, *, hes_vendor: str, hes_job_id: str
    ) -> ProfileReadCommand | None:
        clean_vendor = hes_vendor.strip().lower()
        clean_job = hes_job_id.strip()
        if not clean_vendor or not clean_job:
            return None
        row = (
            await self._session.execute(
                select(ProfileReadCommandRecord).where(
                    ProfileReadCommandRecord.hes_vendor == clean_vendor,
                    ProfileReadCommandRecord.hes_job_id == clean_job,
                )
            )
        ).scalar_one_or_none()
        return profile_read_command_to_domain(row) if row is not None else None

    async def get_commands_and_batches_by_hes_job_ids(
        self, keys: Sequence[tuple[str, str]]
    ) -> tuple[Mapping[tuple[str, str], ProfileReadCommand], Mapping[str, ProfileReadBatch]]:
        return await get_commands_and_batches_by_hes_job_ids_in_session(self._session, keys)

    async def list_overdue_awaiting_commands(
        self, *, now_utc: datetime, limit: int = 250
    ) -> tuple[ProfileReadCommand, ...]:
        return await list_overdue_awaiting_commands_in_session(
            self._session, now_utc=now_utc, limit=limit
        )

    async def claim_due_chunk(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        lease_seconds: int,
        limit: int = 250,
    ) -> ProfileReadDueChunk:
        return await claim_due_profile_read_chunk(
            self._session,
            batch_id=batch_id,
            now_utc=now_utc,
            lease_seconds=lease_seconds,
            limit=limit,
        )

    async def _update_command_row(
        self, command_id: str, values: dict[str, object]
    ) -> Result[None, DomainError]:
        stmt = (
            update(ProfileReadCommandRecord)
            .where(ProfileReadCommandRecord.id == command_id)
            .values(**values)
            .returning(ProfileReadCommandRecord.id)
        )
        res = await self._session.execute(stmt)
        await self._session.flush()
        if res.scalar_one_or_none() is None:
            return Result.fail(
                NotFoundError(
                    code=ProfileReadValidationErrorCode.PROFILE_READ_COMMAND_NOT_FOUND.value,
                    message=f"Profile read command '{command_id}' not found.",
                    remediation_hint="Verify command_id exists before updating.",
                )
            )
        return Result.ok(None)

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
        return await self._update_command_row(
            command_id,
            {
                "status": ProfileReadCommandStatus.RETRY_SCHEDULED.value,
                "attempts_used": attempts_used,
                "next_attempt_at_utc": next_attempt_at_utc,
                "dispatch_lease_expires_at_utc": None,
                "error_code": error_code,
                "error_message": error_message[:1000],
                "hes_vendor": hes_vendor,
                "hes_connection_id": hes_connection_id,
                "bronze_uri": bronze_uri,
                "updated_at_utc": now_utc,
            },
        )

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
        return await self._update_command_row(
            command_id,
            {
                "status": ProfileReadCommandStatus.AWAITING_HES_DATA.value,
                "attempts_used": attempts_used,
                "next_attempt_at_utc": None,
                "dispatch_lease_expires_at_utc": None,
                "hes_vendor": hes_vendor.strip().lower(),
                "hes_connection_id": hes_connection_id,
                "hes_job_id": hes_job_id.strip(),
                "bronze_uri": bronze_uri,
                "updated_at_utc": now_utc,
            },
        )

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
        return await self._update_command_row(
            command_id,
            {
                "status": status.value,
                "attempts_used": attempts_used,
                "next_attempt_at_utc": None,
                "dispatch_lease_expires_at_utc": None,
                "records_published": records_published,
                "delivery_ledger_id": delivery_ledger_id,
                "status_delivery_ledger_id": status_delivery_ledger_id,
                "bronze_uri": bronze_uri,
                "hes_vendor": hes_vendor,
                "hes_connection_id": hes_connection_id,
                "error_code": error_code,
                "error_message": error_message[:1000] if error_message else None,
                "completed_at_utc": now_utc,
                "updated_at_utc": now_utc,
            },
        )

    async def mark_commands_terminal_batch(
        self,
        *,
        updates: Sequence[ProfileReadCommandTerminalUpdate],
        now_utc: datetime,
    ) -> Result[int, DomainError]:
        return await mark_commands_terminal_batch_in_session(
            self._session, updates=updates, now_utc=now_utc
        )

    async def finalize_batch(
        self, *, batch_id: str, now_utc: datetime
    ) -> Result[ProfileReadBatch, DomainError]:
        return await finalize_profile_read_batch_in_session(
            self._session, batch_id=batch_id, now_utc=now_utc
        )

    async def finalize_batches_bulk(
        self, *, batch_ids: Sequence[str], now_utc: datetime
    ) -> Result[int, DomainError]:
        return await finalize_batches_bulk_in_session(
            self._session, batch_ids=batch_ids, now_utc=now_utc
        )


__all__ = ["SqlAlchemyProfileReadRepository"]
