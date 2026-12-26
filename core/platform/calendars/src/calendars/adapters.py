"""Explicit SQLAlchemy Data Mapper adapters for the generic Platform Operational Calendar."""

from __future__ import annotations

from datetime import date

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from calendars.domain import CalendarEventKind, OperationalCalendarEvent
from calendars.models import OperationalCalendarEventRecord
from calendars.ports import CalendarRepositoryPort
from database import SessionProviderPort
from database.exceptions import DatabaseError
from database.interceptors import intercept_db_errors
from database.runners import run_db_read, run_db_write_result
from seedwork import ConflictError, DomainError, Result, ValidationError

MAX_CALENDAR_LIST_LIMIT = 500


def calendar_event_to_domain(record: OperationalCalendarEventRecord) -> OperationalCalendarEvent:
    return OperationalCalendarEvent(
        id=record.id,
        event_date=record.event_date,
        kind=CalendarEventKind(record.kind),
        name=record.name,
        scope_key=record.scope_key,
        is_active=record.is_active,
        created_at_utc=record.created_at_utc,
    )


def calendar_event_to_record(event: OperationalCalendarEvent) -> OperationalCalendarEventRecord:
    return OperationalCalendarEventRecord(
        id=event.id,
        event_date=event.event_date,
        kind=event.kind.value,
        name=event.name,
        scope_key=event.scope_key,
        is_active=event.is_active,
        created_at_utc=event.created_at_utc,
    )


class SqlAlchemyCalendarRepository(CalendarRepositoryPort):
    """Session-scoped PostgreSQL repository for operational calendar events."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
        scope_key: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> tuple[OperationalCalendarEvent, ...]:
        safe_limit = max(1, min(limit, MAX_CALENDAR_LIST_LIMIT))
        safe_offset = max(0, offset)
        stmt = select(OperationalCalendarEventRecord).order_by(
            OperationalCalendarEventRecord.event_date.asc(),
            OperationalCalendarEventRecord.name.asc(),
            OperationalCalendarEventRecord.id.asc(),
        )
        if active_only:
            stmt = stmt.where(OperationalCalendarEventRecord.is_active.is_(True))
        if start_date is not None:
            stmt = stmt.where(OperationalCalendarEventRecord.event_date >= start_date)
        if end_date is not None:
            stmt = stmt.where(OperationalCalendarEventRecord.event_date <= end_date)
        if scope_key is not None and scope_key.strip():
            clean_scope = scope_key.strip()
            stmt = stmt.where(
                or_(
                    OperationalCalendarEventRecord.scope_key.is_(None),
                    OperationalCalendarEventRecord.scope_key == clean_scope,
                )
            )
        stmt = stmt.offset(safe_offset).limit(safe_limit)
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(calendar_event_to_domain(row) for row in rows)

    async def get_by_id(self, event_id: str) -> OperationalCalendarEvent | None:
        stmt = select(OperationalCalendarEventRecord).where(
            OperationalCalendarEventRecord.id == event_id.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else calendar_event_to_domain(record)

    async def save(
        self, event: OperationalCalendarEvent
    ) -> Result[OperationalCalendarEvent, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                stmt = (
                    select(OperationalCalendarEventRecord)
                    .where(OperationalCalendarEventRecord.id == event.id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                existing = (await self._session.execute(stmt)).scalar_one_or_none()
                if existing is None:
                    record = calendar_event_to_record(event)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(calendar_event_to_domain(record))
                existing.event_date = event.event_date
                existing.kind = event.kind.value
                existing.name = event.name
                existing.scope_key = event.scope_key
                existing.is_active = event.is_active
                await self._session.flush()
                return Result.ok(calendar_event_to_domain(existing))
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALENDAR_EVENT_STATE",
                    message=f"Calendar event violated database constraints: {exc}",
                    remediation_hint="Verify event_date, kind, and non-blank event name.",
                )
            )

    async def delete(self, event_id: str) -> Result[bool, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(OperationalCalendarEventRecord)
                        .where(OperationalCalendarEventRecord.id == event_id.strip())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                await self._session.delete(existing)
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(
                ConflictError(
                    code="CALENDAR_EVENT_DELETE_FAILED",
                    message=f"Could not delete calendar event '{event_id}': {exc}",
                    remediation_hint="Retry deleting the calendar event.",
                )
            )


class DatabaseProviderCalendarRepository(CalendarRepositoryPort):
    """Per-operation SessionProviderPort-backed CalendarRepositoryPort for API & worker lifespans."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    async def list_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
        scope_key: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> tuple[OperationalCalendarEvent, ...]:
        return await run_db_read(
            self._db_provider,
            lambda session: SqlAlchemyCalendarRepository(session).list_events(
                start_date=start_date,
                end_date=end_date,
                active_only=active_only,
                scope_key=scope_key,
                limit=limit,
                offset=offset,
            ),
        )

    async def get_by_id(self, event_id: str) -> OperationalCalendarEvent | None:
        return await run_db_read(
            self._db_provider,
            lambda session: SqlAlchemyCalendarRepository(session).get_by_id(event_id),
        )

    async def save(
        self, event: OperationalCalendarEvent
    ) -> Result[OperationalCalendarEvent, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda session: SqlAlchemyCalendarRepository(session).save(event),
        )

    async def delete(self, event_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db_provider,
            lambda session: SqlAlchemyCalendarRepository(session).delete(event_id),
        )


__all__ = [
    "DatabaseProviderCalendarRepository",
    "SqlAlchemyCalendarRepository",
    "calendar_event_to_domain",
    "calendar_event_to_record",
]
