"""SessionProviderPort wrapper delegating to SqlAlchemyCorrelationRepository."""

from __future__ import annotations

from datetime import datetime

from correlation.adapters import SqlAlchemyCorrelationRepository
from correlation.domain import WorkflowCorrelation
from correlation.ports import CorrelationRepositoryPort
from database import SessionProviderPort
from database.runners import run_db_read, run_db_write_result
from seedwork import DomainError, JsonDict, Result


class DatabaseProviderCorrelationRepository(CorrelationRepositoryPort):
    """Per-operation SessionProviderPort wrapper for ``SqlAlchemyCorrelationRepository``."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    async def register(
        self, correlation: WorkflowCorrelation
    ) -> Result[WorkflowCorrelation, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).register(correlation),
        )

    async def attach_secondary_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        secondary_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[WorkflowCorrelation | None, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).attach_secondary_key(
                module_name=module_name,
                correlation_key=correlation_key,
                secondary_key=secondary_key,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def mark_terminal(
        self,
        *,
        module_name: str,
        correlation_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).mark_terminal(
                module_name=module_name,
                correlation_key=correlation_key,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def get_by_id(self, correlation_id: str) -> WorkflowCorrelation | None:
        return await run_db_read(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).get_by_id(correlation_id),
        )

    async def find_by_key(
        self,
        *,
        correlation_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        return await run_db_read(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).find_by_key(
                correlation_key=correlation_key,
                module_name=module_name,
                connection_id=connection_id,
                vendor=vendor,
            ),
        )

    async def find_by_secondary_key(
        self,
        *,
        secondary_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        return await run_db_read(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).find_by_secondary_key(
                secondary_key=secondary_key,
                module_name=module_name,
                connection_id=connection_id,
                vendor=vendor,
            ),
        )

    async def list_active_by_group_key(
        self,
        *,
        group_key: str,
        module_name: str | None = None,
        signal_name: str | None = None,
    ) -> tuple[WorkflowCorrelation, ...]:
        return await run_db_read(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).list_active_by_group_key(
                group_key=group_key,
                module_name=module_name,
                signal_name=signal_name,
            ),
        )

    async def record_late_signal(
        self,
        *,
        correlation_id: str,
        payload: JsonDict | None = None,
        received_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).record_late_signal(
                correlation_id=correlation_id,
                payload=payload,
                received_at_utc=received_at_utc,
            ),
        )

    async def prune_expired(
        self,
        *,
        cutoff_utc: datetime,
        batch_size: int = 1000,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyCorrelationRepository(s).prune_expired(
                cutoff_utc=cutoff_utc,
                batch_size=batch_size,
            ),
        )


__all__ = ["DatabaseProviderCorrelationRepository"]
