"""Narrow PostgreSQL integration tests for Platform Operational Calendar repositories."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, date, datetime

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from calendars import (
    CalendarEventKind,
    OperationalCalendarEvent,
)
from calendars.adapters import (
    DatabaseProviderCalendarRepository,
    SqlAlchemyCalendarRepository,
)
from database import DatabaseProvider

DEFAULT_PG_URL = "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena"


@pytest_asyncio.fixture
async def calendar_db_session() -> AsyncIterator[AsyncSession]:
    url = os.environ.get("INTEGRENA_DATABASE_URL", DEFAULT_PG_URL)
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()


@pytest.mark.narrow_integration
async def test_sqlalchemy_calendar_repository_crud_lifecycle_pg(
    calendar_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCalendarRepository(calendar_db_session)
    now = datetime(2026, 7, 1, 10, 0, tzinfo=UTC)

    created = OperationalCalendarEvent.create(
        event_date=date(2026, 12, 25),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="Winter Holiday PG Test",
        scope_key="ZONE-A-TEST",
        now_utc=now,
    ).unwrap()
    saved = (await repo.save(created)).unwrap()
    assert saved.id == created.id

    fetched = await repo.get_by_id(f"  {saved.id}  ")
    assert fetched is not None
    assert fetched.name == "Winter Holiday PG Test"
    assert await repo.get_by_id("ig_cal_nonexistent_pg") is None

    updated_event = replace(
        saved,
        name="Winter Holiday Extended",
        kind=CalendarEventKind.OPERATIONAL_BLACKOUT,
        event_date=date(2026, 12, 29),
        is_active=False,
    )
    persisted_update = (await repo.save(updated_event)).unwrap()
    assert persisted_update.name == "Winter Holiday Extended"
    assert persisted_update.kind is CalendarEventKind.OPERATIONAL_BLACKOUT
    assert persisted_update.event_date == date(2026, 12, 29)
    assert persisted_update.is_active is False

    assert (await repo.delete(saved.id)).unwrap() is True
    assert await repo.get_by_id(saved.id) is None
    assert (await repo.delete(saved.id)).unwrap() is False


@pytest.mark.narrow_integration
async def test_sqlalchemy_calendar_repository_query_filters_pg(
    calendar_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCalendarRepository(calendar_db_session)
    now = datetime(2026, 7, 1, 10, 0, tzinfo=UTC)

    org_holiday = OperationalCalendarEvent.create(
        event_date=date(2026, 12, 25),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="Winter Holiday Filter Test",
        now_utc=now,
    ).unwrap()
    zone_a = OperationalCalendarEvent.create(
        event_date=date(2026, 12, 26),
        kind=CalendarEventKind.EMERGENCY_MORATORIUM,
        name="Zone A Moratorium Filter Test",
        scope_key="ZONE-A-TEST",
        now_utc=now,
    ).unwrap()
    zone_b = OperationalCalendarEvent.create(
        event_date=date(2026, 12, 27),
        kind=CalendarEventKind.OPERATIONAL_BLACKOUT,
        name="Zone B Blackout Filter Test",
        scope_key="ZONE-B-TEST",
        now_utc=now,
    ).unwrap()
    inactive_event = OperationalCalendarEvent.create(
        event_date=date(2026, 12, 28),
        kind=CalendarEventKind.OBSERVANCE,
        name="Inactive Observance Filter Test",
        is_active=False,
        now_utc=now,
    ).unwrap()

    for ev in (org_holiday, zone_a, zone_b, inactive_event):
        (await repo.save(ev)).unwrap()

    active_range = await repo.list_events(
        start_date=date(2026, 12, 25),
        end_date=date(2026, 12, 28),
        active_only=True,
    )
    active_ids = {ev.id for ev in active_range}
    assert {org_holiday.id, zone_a.id, zone_b.id}.issubset(active_ids)
    assert inactive_event.id not in active_ids

    all_range = await repo.list_events(
        start_date=date(2026, 12, 25),
        end_date=date(2026, 12, 28),
        active_only=False,
    )
    assert inactive_event.id in {ev.id for ev in all_range}

    scoped = await repo.list_events(
        start_date=date(2026, 12, 25),
        end_date=date(2026, 12, 28),
        scope_key="ZONE-A-TEST",
    )
    scoped_ids = {ev.id for ev in scoped}
    assert org_holiday.id in scoped_ids
    assert zone_a.id in scoped_ids
    assert zone_b.id not in scoped_ids

    paged = await repo.list_events(
        start_date=date(2026, 12, 25),
        end_date=date(2026, 12, 28),
        limit=1,
        offset=1,
    )
    assert len(paged) == 1


@pytest.mark.narrow_integration
async def test_sqlalchemy_calendar_repository_rejects_db_constraint_violation_pg(
    calendar_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCalendarRepository(calendar_db_session)
    invalid = OperationalCalendarEvent(
        id="ig_cal_invalid_blank_name",
        event_date=date(2026, 12, 30),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="",
        created_at_utc=datetime(2026, 7, 1, 10, 0, tzinfo=UTC),
    )
    res = await repo.save(invalid)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_CALENDAR_EVENT_STATE"


@pytest.mark.narrow_integration
async def test_database_provider_calendar_repository_roundtrip_pg() -> None:
    url = os.environ.get("INTEGRENA_DATABASE_URL", DEFAULT_PG_URL)
    provider = DatabaseProvider.from_url(url)
    repo = DatabaseProviderCalendarRepository(provider)
    ev = OperationalCalendarEvent.create(
        event_date=date(2027, 1, 1),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="New Year Provider Roundtrip",
        scope_key="ZONE-PROVIDER-TEST",
        now_utc=datetime(2026, 7, 1, 10, 0, tzinfo=UTC),
    ).unwrap()
    try:
        saved = (await repo.save(ev)).unwrap()
        assert saved.id == ev.id
        fetched = await repo.get_by_id(saved.id)
        assert fetched is not None
        assert fetched.name == "New Year Provider Roundtrip"
        listed = await repo.list_events(
            start_date=date(2027, 1, 1),
            end_date=date(2027, 1, 1),
            scope_key="ZONE-PROVIDER-TEST",
        )
        assert any(item.id == saved.id for item in listed)
    finally:
        await repo.delete(ev.id)
        await provider.close()
