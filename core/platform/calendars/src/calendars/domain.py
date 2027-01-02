"""Pure domain models for the industry-agnostic Platform Operational Calendar."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from enum import StrEnum
from typing import Final

from seedwork import DomainError, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc


class CalendarIdPrefix(StrEnum):
    """Canonical entity ID prefix for operational calendar events."""

    EVENT = "ig_cal"


class CalendarEventKind(StrEnum):
    """Generic operational calendar event categories governing scheduling & dispatch windows."""

    PUBLIC_HOLIDAY = "PUBLIC_HOLIDAY"
    OBSERVANCE = "OBSERVANCE"
    EMERGENCY_MORATORIUM = "EMERGENCY_MORATORIUM"
    OPERATIONAL_BLACKOUT = "OPERATIONAL_BLACKOUT"


HOLIDAY_CALENDAR_KINDS: Final[frozenset[CalendarEventKind]] = frozenset(
    {CalendarEventKind.PUBLIC_HOLIDAY, CalendarEventKind.OBSERVANCE}
)

BLACKOUT_CALENDAR_KINDS: Final[frozenset[CalendarEventKind]] = frozenset(
    {CalendarEventKind.EMERGENCY_MORATORIUM, CalendarEventKind.OPERATIONAL_BLACKOUT}
)


@dataclass(frozen=True)
class OperationalCalendarEvent:
    """Organization-wide or scoped holiday, observance, moratorium, or operational blackout date."""

    id: str
    event_date: date
    kind: CalendarEventKind
    name: str
    scope_key: str | None = None
    is_active: bool = True
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    def matches_scope(self, scope_key: str | None) -> bool:
        """Return True if this event applies org-wide (scope_key is None) or matches scope_key."""
        if self.scope_key is None:
            return True
        return scope_key is not None and self.scope_key == scope_key

    @classmethod
    def create(
        cls,
        *,
        event_date: date,
        kind: CalendarEventKind,
        name: str,
        scope_key: str | None = None,
        is_active: bool = True,
        now_utc: datetime | None = None,
        event_id: str | None = None,
    ) -> Result[OperationalCalendarEvent, DomainError]:
        clean_name = name.strip()
        if not clean_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALENDAR_EVENT_NAME",
                    message="Calendar event name must be non-empty.",
                    remediation_hint="Provide a descriptive holiday, moratorium, or blackout name.",
                )
            )
        if len(clean_name) > 160:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALENDAR_EVENT_NAME",
                    message="Calendar event name must be at most 160 characters.",
                    remediation_hint="Shorten the event name to 160 characters or fewer.",
                )
            )
        clean_scope = scope_key.strip() if scope_key and scope_key.strip() else None
        if clean_scope is not None and len(clean_scope) > 128:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALENDAR_SCOPE_KEY",
                    message="Calendar scope_key must be at most 128 characters.",
                    remediation_hint="Use a concise scope key (e.g., region, site, or zone code).",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        resolved_id = (event_id.strip() if event_id and event_id.strip() else None) or generate_id(
            CalendarIdPrefix.EVENT
        )
        return Result.ok(
            cls(
                id=resolved_id,
                event_date=event_date,
                kind=kind,
                name=clean_name,
                scope_key=clean_scope,
                is_active=is_active,
                created_at_utc=ts,
            )
        )


__all__ = [
    "BLACKOUT_CALENDAR_KINDS",
    "HOLIDAY_CALENDAR_KINDS",
    "CalendarEventKind",
    "CalendarIdPrefix",
    "OperationalCalendarEvent",
]
