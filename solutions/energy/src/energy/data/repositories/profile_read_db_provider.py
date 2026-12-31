"""Session-per-operation DatabaseProvider adapter for ProfileReadRepositoryPort."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.data.repositories.profile_read_repository import SqlAlchemyProfileReadRepository
from energy.domain.models import (
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadCommandTerminalUpdate,
    ProfileReadCreateReceipt,
    ProfileReadDueChunk,
    ProfileReadRepositoryPort,
)
from seedwork import DomainError, OpsPage, Result


class DatabaseProviderProfileReadRepository(ProfileReadRepositoryPort):
    """Session-per-operation ProfileReadRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def create_batch_idempotent(
        self,
        *,
        batch: ProfileReadBatch,
        commands: Sequence[ProfileReadCommand],
    ) -> Result[ProfileReadCreateReceipt, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).create_batch_idempotent(
                batch=batch, commands=commands
            ),
        )

    async def get_batch_by_id(self, batch_id: str) -> ProfileReadBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).get_batch_by_id(batch_id),
        )

    async def list_batches(
        self,
        *,
        status: ProfileReadBatchStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ProfileReadBatch]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).list_batches(
                status=status, limit=limit, offset=offset
            ),
        )

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[ProfileReadCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).get_commands_by_ids(command_ids),
        )

    async def get_command_by_hes_job_id(
        self, *, hes_vendor: str, hes_job_id: str
    ) -> ProfileReadCommand | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).get_command_by_hes_job_id(
                hes_vendor=hes_vendor, hes_job_id=hes_job_id
            ),
        )

    async def get_commands_and_batches_by_hes_job_ids(
        self, keys: Sequence[tuple[str, str]]
    ) -> tuple[Mapping[tuple[str, str], ProfileReadCommand], Mapping[str, ProfileReadBatch]]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).get_commands_and_batches_by_hes_job_ids(
                keys
            ),
        )

    async def list_overdue_awaiting_commands(
        self, *, now_utc: datetime, limit: int = 250
    ) -> tuple[ProfileReadCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).list_overdue_awaiting_commands(
                now_utc=now_utc, limit=limit
            ),
        )

    async def claim_due_chunk(
        self,
        *,
        batch_id: str,
        now_utc: datetime,
        lease_seconds: int,
        limit: int = 250,
    ) -> ProfileReadDueChunk:
        async with self._db.session() as session:
            result = await SqlAlchemyProfileReadRepository(session).claim_due_chunk(
                batch_id=batch_id,
                now_utc=now_utc,
                lease_seconds=lease_seconds,
                limit=limit,
            )
            await session.commit()
            return result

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
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).mark_command_retry(
                command_id=command_id,
                attempts_used=attempts_used,
                next_attempt_at_utc=next_attempt_at_utc,
                error_code=error_code,
                error_message=error_message,
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                bronze_uri=bronze_uri,
                now_utc=now_utc,
            ),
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
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).mark_command_awaiting_hes_data(
                command_id=command_id,
                attempts_used=attempts_used,
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                hes_job_id=hes_job_id,
                bronze_uri=bronze_uri,
                now_utc=now_utc,
            ),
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
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).mark_command_terminal(
                command_id=command_id,
                status=status,
                attempts_used=attempts_used,
                records_published=records_published,
                delivery_ledger_id=delivery_ledger_id,
                status_delivery_ledger_id=status_delivery_ledger_id,
                bronze_uri=bronze_uri,
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                error_code=error_code,
                error_message=error_message,
                now_utc=now_utc,
            ),
        )

    async def mark_commands_terminal_batch(
        self,
        *,
        updates: Sequence[ProfileReadCommandTerminalUpdate],
        now_utc: datetime,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).mark_commands_terminal_batch(
                updates=updates, now_utc=now_utc
            ),
        )

    async def finalize_batch(
        self, *, batch_id: str, now_utc: datetime
    ) -> Result[ProfileReadBatch, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).finalize_batch(
                batch_id=batch_id, now_utc=now_utc
            ),
        )

    async def finalize_batches_bulk(
        self, *, batch_ids: Sequence[str], now_utc: datetime
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyProfileReadRepository(s).finalize_batches_bulk(
                batch_ids=batch_ids, now_utc=now_utc
            ),
        )


__all__ = ["DatabaseProviderProfileReadRepository"]
