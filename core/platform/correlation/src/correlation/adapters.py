"""SQLAlchemy 2.0 repositories for the generic Platform Workflow Correlation store."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from correlation._mapping import (
    correlation_to_domain,
    correlation_to_record,
    db_error_to_domain,
)
from correlation.domain import WorkflowCorrelation
from correlation.models import WorkflowCorrelationRecord
from correlation.ports import CorrelationRepositoryPort
from database.exceptions import DatabaseError
from database.interceptors import intercept_db_errors
from seedwork import DomainError, JsonDict, Result, ValidationError


class SqlAlchemyCorrelationRepository(CorrelationRepositoryPort):
    """Session-scoped PostgreSQL repository for ``platform_workflow_correlations``."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _load_for_update(
        self, *, module_name: str, correlation_key: str
    ) -> WorkflowCorrelationRecord | None:
        stmt = (
            select(WorkflowCorrelationRecord)
            .where(
                WorkflowCorrelationRecord.module_name == module_name,
                WorkflowCorrelationRecord.correlation_key == correlation_key,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def register(
        self, correlation: WorkflowCorrelation
    ) -> Result[WorkflowCorrelation, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = await self._load_for_update(
                    module_name=correlation.module_name,
                    correlation_key=correlation.correlation_key,
                )
                if existing is None:
                    record = correlation_to_record(correlation)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(correlation_to_domain(record))
                existing.workflow_id = correlation.workflow_id
                existing.workflow_type = correlation.workflow_type
                existing.signal_name = correlation.signal_name
                if correlation.secondary_key is not None:
                    existing.secondary_key = correlation.secondary_key
                if correlation.group_key is not None:
                    existing.group_key = correlation.group_key
                if correlation.connection_id is not None:
                    existing.connection_id = correlation.connection_id
                if correlation.vendor is not None:
                    existing.vendor = correlation.vendor
                if correlation.expires_at_utc is not None:
                    existing.expires_at_utc = correlation.expires_at_utc
                existing.is_terminal = correlation.is_terminal
                existing.updated_at_utc = correlation.updated_at_utc
                await self._session.flush()
                return Result.ok(correlation_to_domain(existing))
        except DatabaseError as exc:
            return Result.fail(db_error_to_domain(exc))

    async def attach_secondary_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        secondary_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[WorkflowCorrelation | None, DomainError]:
        clean_mod = module_name.strip().lower()
        clean_key = correlation_key.strip()
        clean_sec = secondary_key.strip()
        if not clean_mod or not clean_key or not clean_sec:
            return Result.fail(
                ValidationError(
                    code="INVALID_SECONDARY_KEY",
                    message="module_name, correlation_key, and secondary_key must be non-blank.",
                    remediation_hint="Provide valid non-blank correlation identifiers.",
                )
            )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = await self._load_for_update(
                    module_name=clean_mod,
                    correlation_key=clean_key,
                )
                if existing is None:
                    return Result.ok(None)
                existing.secondary_key = clean_sec
                existing.updated_at_utc = (
                    updated_at_utc.astimezone(UTC)
                    if updated_at_utc is not None
                    else datetime.now(UTC)
                )
                await self._session.flush()
                return Result.ok(correlation_to_domain(existing))
        except DatabaseError as exc:
            return Result.fail(db_error_to_domain(exc))

    async def mark_terminal(
        self,
        *,
        module_name: str,
        correlation_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        clean_mod = module_name.strip().lower()
        clean_key = correlation_key.strip()
        if not clean_mod or not clean_key:
            return Result.ok(False)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = await self._load_for_update(
                    module_name=clean_mod,
                    correlation_key=clean_key,
                )
                if existing is None:
                    return Result.ok(False)
                existing.is_terminal = True
                existing.updated_at_utc = (
                    updated_at_utc.astimezone(UTC)
                    if updated_at_utc is not None
                    else datetime.now(UTC)
                )
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(db_error_to_domain(exc))

    async def get_by_id(self, correlation_id: str) -> WorkflowCorrelation | None:
        clean_id = correlation_id.strip()
        if not clean_id:
            return None
        stmt = select(WorkflowCorrelationRecord).where(WorkflowCorrelationRecord.id == clean_id)
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else correlation_to_domain(record)

    async def find_by_key(
        self,
        *,
        correlation_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        clean_key = correlation_key.strip()
        if not clean_key:
            return None
        stmt = select(WorkflowCorrelationRecord).where(
            WorkflowCorrelationRecord.correlation_key == clean_key
        )
        if module_name is not None and module_name.strip():
            stmt = stmt.where(WorkflowCorrelationRecord.module_name == module_name.strip().lower())
        stmt = stmt.order_by(WorkflowCorrelationRecord.updated_at_utc.desc())
        rows = (await self._session.execute(stmt)).scalars().all()
        for row in rows:
            domain = correlation_to_domain(row)
            if domain.matches_scope(connection_id=connection_id, vendor=vendor):
                return domain
        return None

    async def find_by_secondary_key(
        self,
        *,
        secondary_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        clean_sec = secondary_key.strip()
        if not clean_sec:
            return None
        stmt = select(WorkflowCorrelationRecord).where(
            WorkflowCorrelationRecord.secondary_key == clean_sec
        )
        if module_name is not None and module_name.strip():
            stmt = stmt.where(WorkflowCorrelationRecord.module_name == module_name.strip().lower())
        stmt = stmt.order_by(WorkflowCorrelationRecord.updated_at_utc.desc())
        rows = (await self._session.execute(stmt)).scalars().all()
        for row in rows:
            domain = correlation_to_domain(row)
            if domain.matches_scope(connection_id=connection_id, vendor=vendor):
                return domain
        return None

    async def list_active_by_group_key(
        self,
        *,
        group_key: str,
        module_name: str | None = None,
        signal_name: str | None = None,
    ) -> tuple[WorkflowCorrelation, ...]:
        clean_group = group_key.strip()
        if not clean_group:
            return ()
        stmt = (
            select(WorkflowCorrelationRecord)
            .where(
                WorkflowCorrelationRecord.group_key == clean_group,
                WorkflowCorrelationRecord.is_terminal.is_(False),
            )
            .order_by(WorkflowCorrelationRecord.created_at_utc.asc())
        )
        if module_name is not None and module_name.strip():
            stmt = stmt.where(WorkflowCorrelationRecord.module_name == module_name.strip().lower())
        if signal_name is not None and signal_name.strip():
            stmt = stmt.where(WorkflowCorrelationRecord.signal_name == signal_name.strip())
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(correlation_to_domain(row) for row in rows)

    async def record_late_signal(
        self,
        *,
        correlation_id: str,
        payload: JsonDict | None = None,
        received_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        clean_id = correlation_id.strip()
        if not clean_id:
            return Result.ok(False)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                stmt = (
                    select(WorkflowCorrelationRecord)
                    .where(WorkflowCorrelationRecord.id == clean_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                existing = (await self._session.execute(stmt)).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                now = (
                    received_at_utc.astimezone(UTC)
                    if received_at_utc is not None
                    else datetime.now(UTC)
                )
                existing.late_signal_count = int(existing.late_signal_count) + 1
                existing.last_late_signal_at_utc = now
                existing.last_late_payload_json = dict(payload) if payload is not None else None
                existing.updated_at_utc = now
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(db_error_to_domain(exc))

    async def prune_expired(
        self,
        *,
        cutoff_utc: datetime,
        batch_size: int = 1000,
    ) -> Result[int, DomainError]:
        if isinstance(batch_size, bool) or batch_size < 1:
            return Result.fail(
                ValidationError(
                    code="INVALID_PRUNE_BATCH_SIZE",
                    message="batch_size must be a positive integer.",
                    remediation_hint="Provide batch_size >= 1.",
                )
            )
        norm_cutoff = cutoff_utc.astimezone(UTC)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                id_subquery = (
                    select(WorkflowCorrelationRecord.id)
                    .where(
                        WorkflowCorrelationRecord.expires_at_utc.is_not(None),
                        WorkflowCorrelationRecord.expires_at_utc <= norm_cutoff,
                    )
                    .order_by(WorkflowCorrelationRecord.expires_at_utc.asc())
                    .limit(batch_size)
                )
                del_stmt = (
                    delete(WorkflowCorrelationRecord)
                    .where(WorkflowCorrelationRecord.id.in_(id_subquery))
                    .returning(WorkflowCorrelationRecord.id)
                )
                deleted_ids = (await self._session.execute(del_stmt)).scalars().all()
                await self._session.flush()
                return Result.ok(len(deleted_ids))
        except DatabaseError as exc:
            return Result.fail(db_error_to_domain(exc))


__all__ = [
    "SqlAlchemyCorrelationRepository",
    "correlation_to_domain",
    "correlation_to_record",
]
