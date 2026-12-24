"""SQLAlchemy Data Mapper repository for HES On-Demand Profile Read control-plane tables."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy.data.repositories._profile_read_claim import claim_due_profile_read_chunk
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
    ProfileReadCreateReceipt,
    ProfileReadDueChunk,
    ProfileReadRepositoryPort,
    ProfileReadValidationErrorCode,
)
from energy.domain.rules import compute_batch_terminal_status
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
                    message=(
                        f"requestId '{existing.request_id}' already exists for "
                        f"'{existing.source_system}' with a different payload."
                    ),
                    remediation_hint="Use a new requestId for modified request parameters.",
                )
            )
        return Result.ok(
            ProfileReadCreateReceipt(
                batch=profile_read_batch_to_domain(existing),
                is_replay=True,
            )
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
        count_stmt = select(func.count()).select_from(ProfileReadBatchRecord)
        rows_stmt = (
            select(ProfileReadBatchRecord)
            .order_by(
                ProfileReadBatchRecord.created_at_utc.desc(), ProfileReadBatchRecord.id.desc()
            )
            .limit(max(1, min(limit, 200)))
            .offset(max(0, offset))
        )
        if status is not None:
            count_stmt = count_stmt.where(ProfileReadBatchRecord.status == status.value)
            rows_stmt = rows_stmt.where(ProfileReadBatchRecord.status == status.value)
        total = int((await self._session.execute(count_stmt)).scalar_one())
        rows = (await self._session.execute(rows_stmt)).scalars().all()
        return OpsPage(
            items=tuple(profile_read_batch_to_domain(row) for row in rows),
            total_count=total,
        )

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[ProfileReadCommand, ...]:
        if not command_ids:
            return ()
        rows = (
            (
                await self._session.execute(
                    select(ProfileReadCommandRecord).where(
                        ProfileReadCommandRecord.id.in_(list(command_ids))
                    )
                )
            )
            .scalars()
            .all()
        )
        by_id = {row.id: profile_read_command_to_domain(row) for row in rows}
        return tuple(by_id[cid] for cid in command_ids if cid in by_id)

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
        res = await self._session.execute(
            update(ProfileReadCommandRecord)
            .where(ProfileReadCommandRecord.id == command_id)
            .values(
                status=ProfileReadCommandStatus.RETRY_SCHEDULED.value,
                attempts_used=attempts_used,
                next_attempt_at_utc=next_attempt_at_utc,
                dispatch_lease_expires_at_utc=None,
                error_code=error_code,
                error_message=error_message[:1000],
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                bronze_uri=bronze_uri,
                updated_at_utc=now_utc,
            )
            .returning(ProfileReadCommandRecord.id)
        )
        await self._session.flush()
        if res.scalar_one_or_none() is None:
            return Result.fail(
                NotFoundError(
                    code=ProfileReadValidationErrorCode.PROFILE_READ_COMMAND_NOT_FOUND.value,
                    message=f"Profile read command '{command_id}' not found.",
                    remediation_hint="Verify command_id exists in profile_read_commands before updating.",
                )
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
        res = await self._session.execute(
            update(ProfileReadCommandRecord)
            .where(ProfileReadCommandRecord.id == command_id)
            .values(
                status=status.value,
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
                error_message=error_message[:1000] if error_message else None,
                completed_at_utc=now_utc,
                updated_at_utc=now_utc,
            )
            .returning(ProfileReadCommandRecord.id)
        )
        await self._session.flush()
        if res.scalar_one_or_none() is None:
            return Result.fail(
                NotFoundError(
                    code=ProfileReadValidationErrorCode.PROFILE_READ_COMMAND_NOT_FOUND.value,
                    message=f"Profile read command '{command_id}' not found.",
                    remediation_hint="Verify command_id exists in profile_read_commands before updating.",
                )
            )
        return Result.ok(None)

    async def finalize_batch(
        self, *, batch_id: str, now_utc: datetime
    ) -> Result[ProfileReadBatch, DomainError]:
        batch_row = (
            await self._session.execute(
                select(ProfileReadBatchRecord)
                .where(ProfileReadBatchRecord.id == batch_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if batch_row is None:
            return Result.fail(
                NotFoundError(
                    code=ProfileReadValidationErrorCode.PROFILE_READ_BATCH_NOT_FOUND.value,
                    message=f"Profile read batch '{batch_id}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/profile-reads before finalizing.",
                )
            )

        counts_rows = (
            await self._session.execute(
                select(ProfileReadCommandRecord.status, func.count())
                .where(ProfileReadCommandRecord.batch_id == batch_id)
                .group_by(ProfileReadCommandRecord.status)
            )
        ).all()
        counts = {str(status): int(cnt) for status, cnt in counts_rows}
        batch_row.succeeded_count = counts.get(ProfileReadCommandStatus.SUCCESS.value, 0)
        batch_row.partial_count = counts.get(ProfileReadCommandStatus.PARTIAL_SUCCESS.value, 0)
        batch_row.no_data_count = counts.get(ProfileReadCommandStatus.NO_DATA.value, 0)
        batch_row.failed_count = counts.get(ProfileReadCommandStatus.FAILED.value, 0)
        batch_row.expired_count = counts.get(ProfileReadCommandStatus.EXPIRED.value, 0)
        batch_row.status = compute_batch_terminal_status(
            total_devices=batch_row.total_devices,
            succeeded_count=batch_row.succeeded_count,
            partial_count=batch_row.partial_count,
            no_data_count=batch_row.no_data_count,
            failed_count=batch_row.failed_count,
            expired_count=batch_row.expired_count,
        ).value
        batch_row.completed_at_utc = now_utc
        await self._session.flush()
        return Result.ok(profile_read_batch_to_domain(batch_row))


__all__ = ["SqlAlchemyProfileReadRepository"]
