"""Pure unit tests for OperationalCalendarEvent domain validation and scope matching."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from calendars.domain import (
    BLACKOUT_CALENDAR_KINDS,
    HOLIDAY_CALENDAR_KINDS,
    CalendarEventKind,
    OperationalCalendarEvent,
)


@pytest.mark.unit
def test_create_operational_calendar_event_normalizes_fields() -> None:
    now = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
    res = OperationalCalendarEvent.create(
        event_date=date(2026, 7, 4),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="  Independence Day  ",
        scope_key="   ",
        now_utc=now,
    )
    assert res.is_ok
    ev = res.unwrap()
    assert ev.id.startswith("ig_cal_")
    assert ev.name == "Independence Day"
    assert ev.scope_key is None
    assert ev.is_active is True
    assert ev.created_at_utc == now


@pytest.mark.unit
def test_create_operational_calendar_event_rejects_blank_name() -> None:
    res = OperationalCalendarEvent.create(
        event_date=date(2026, 7, 4),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="   ",
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_CALENDAR_EVENT_NAME"


@pytest.mark.unit
def test_matches_scope_filtering() -> None:
    org_wide = OperationalCalendarEvent.create(
        event_date=date(2026, 12, 25),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="Christmas Day",
    ).unwrap()
    assert org_wide.matches_scope(None) is True
    assert org_wide.matches_scope("FDR-NORTH-12") is True

    scoped = OperationalCalendarEvent.create(
        event_date=date(2026, 8, 12),
        kind=CalendarEventKind.EMERGENCY_MORATORIUM,
        name="Heat Wave Moratorium",
        scope_key="FDR-NORTH-12",
    ).unwrap()
    assert scoped.matches_scope("FDR-NORTH-12") is True
    assert scoped.matches_scope("FDR-SOUTH-04") is False
    assert scoped.matches_scope(None) is False


@pytest.mark.unit
def test_calendar_kind_groupings_partition_all_kinds() -> None:
    expected_holidays = frozenset({CalendarEventKind.PUBLIC_HOLIDAY, CalendarEventKind.OBSERVANCE})
    expected_blackouts = frozenset(
        {CalendarEventKind.EMERGENCY_MORATORIUM, CalendarEventKind.OPERATIONAL_BLACKOUT}
    )
    assert expected_holidays == HOLIDAY_CALENDAR_KINDS
    assert expected_blackouts == BLACKOUT_CALENDAR_KINDS
    assert frozenset(CalendarEventKind) == (HOLIDAY_CALENDAR_KINDS | BLACKOUT_CALENDAR_KINDS)
