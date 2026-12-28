"""Narrow PostgreSQL 16 SAVEPOINT integration tests for trace_record_links and trace writes."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider
from strace import (
    SqlAlchemyTraceRecordLinkRepository,
    SqlAlchemyTraceRepository,
    TraceEvent,
    TraceRecordLink,
)


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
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
@pytest.mark.asyncio
async def test_trace_record_link_bulk_upsert_updates_on_conflict_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyTraceRecordLinkRepository(db_session)
    ts = datetime(2026, 12, 27, 15, 0, 0, tzinfo=UTC)
    first = TraceRecordLink.create(
        trace_id="ig_trc_pg_link_1",
        entity_key="consumers",
        record_id="ig_cns_pg_1",
        display_key="ACCT-PG-1",
        status="PENDING",
        delivery_status="QUEUED",
        created_at_utc=ts,
    )
    updated = TraceRecordLink.create(
        trace_id="ig_trc_pg_link_1",
        entity_key="consumers",
        record_id="ig_cns_pg_1",
        display_key="ACCT-PG-1",
        summary="Synced cleanly",
        status="ACTIVE",
        delivery_status="SYNCED",
        created_at_utc=ts,
    )
    res_first = await repo.bulk_upsert((first,))
    assert res_first.is_ok
    assert res_first.unwrap() == 1

    res_second = await repo.bulk_upsert((updated,))
    assert res_second.is_ok
    assert await repo.count_by_trace_id("ig_trc_pg_link_1") == 1

    rows = await repo.list_by_trace_id("ig_trc_pg_link_1")
    assert len(rows) == 1
    assert rows[0].status == "ACTIVE"
    assert rows[0].delivery_status == "SYNCED"
    assert rows[0].summary == "Synced cleanly"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_trace_record_link_list_by_record_returns_latest_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyTraceRecordLinkRepository(db_session)
    earlier = TraceRecordLink.create(
        trace_id="ig_trc_pg_old",
        entity_key="meters",
        record_id="ig_mtr_pg_9",
        display_key="MTR-009",
        created_at_utc=datetime(2026, 12, 27, 10, 0, 0, tzinfo=UTC),
    )
    later = TraceRecordLink.create(
        trace_id="ig_trc_pg_new",
        entity_key="meters",
        record_id="ig_mtr_pg_9",
        display_key="MTR-009",
        created_at_utc=datetime(2026, 12, 27, 12, 0, 0, tzinfo=UTC),
    )
    res = await repo.bulk_upsert((earlier, later))
    assert res.is_ok
    assert res.unwrap() == 2

    found = await repo.list_by_record("meters", "ig_mtr_pg_9")
    assert [row.trace_id for row in found] == ["ig_trc_pg_new", "ig_trc_pg_old"]


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_trace_repository_save_trace_event_returns_ok_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyTraceRepository(db_session)
    evt = TraceEvent(
        id="ig_tev_pg_ok_1",
        trace_id="ig_trc_pg_ok_1",
        original_trace_id="ig_trc_pg_ok_1",
        correlation_id="CORR-PG-1",
        event_type="COMPLETED",
        actor="worker.connection_entity_sync",
    )
    save_res = await repo.save_trace_event(evt)
    assert save_res.is_ok
    events = await repo.list_trace_events("ig_trc_pg_ok_1")
    assert len(events) == 1
    assert events[0].event_type == "COMPLETED"
