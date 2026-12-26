"""Abstract repository port for the industry-agnostic Platform Operational Calendar."""

from __future__ import annotations

from datetime import date
from typing import Protocol, runtime_checkable

from calendars.domain import OperationalCalendarEvent
from seedwork import DomainError, Result


@runtime_checkable
class CalendarRepositoryPort(Protocol):
    """Durable store for organization-wide and scoped operational calendar events."""

    async def list_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
        scope_key: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> tuple[OperationalCalendarEvent, ...]: ...

    async def get_by_id(self, event_id: str) -> OperationalCalendarEvent | None: ...

    async def save(
        self, event: OperationalCalendarEvent
    ) -> Result[OperationalCalendarEvent, DomainError]: ...

    async def delete(self, event_id: str) -> Result[bool, DomainError]: ...


__all__ = ["CalendarRepositoryPort"]
