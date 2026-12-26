"""Industry-agnostic Platform Operational Calendar capability (pure domain & ports).

Submodules requiring SQLAlchemy/database adapters are imported explicitly so importing
``calendars`` never loads ``sqlalchemy`` into lightweight domain or Temporal workflow callers:
- ``calendars.models``: SQLAlchemy 2.0 ORM ``OperationalCalendarEventRecord``
- ``calendars.adapters``: Concrete ``SqlAlchemyCalendarRepository`` & ``DatabaseProviderCalendarRepository``
"""

from calendars.domain import (
    BLACKOUT_CALENDAR_KINDS,
    HOLIDAY_CALENDAR_KINDS,
    CalendarEventKind,
    CalendarIdPrefix,
    OperationalCalendarEvent,
)
from calendars.ports import CalendarRepositoryPort

__all__ = [
    "BLACKOUT_CALENDAR_KINDS",
    "HOLIDAY_CALENDAR_KINDS",
    "CalendarEventKind",
    "CalendarIdPrefix",
    "CalendarRepositoryPort",
    "OperationalCalendarEvent",
]
