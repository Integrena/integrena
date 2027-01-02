"""Unit tests for TraceRecordLink domain invariants and strace repository adapters."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import cast

import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort
from strace import (
    TRACE_RECORD_LINK_ID_PREFIX,
    DatabaseProviderTraceRecordLinkRepository,
    DatabaseProviderTraceRepository,
    SqlAlchemyTraceRecordLinkRepository,
    SqlAlchemyTraceRepository,
    TraceEvent,
    TraceRecordLink,
    TraceRecordLinkRecord,
)
from strace.record_link_repository import trace_record_link_to_domain


class _ScalarResult:
    def __init__(self, rows: list[object]) -> None:
        self._rows = rows

    def all(self) -> list[object]:
        return list(self._rows)


class _ExecuteResult:
    def __init__(self, *, rows: list[object] | None = None, scalar: object = None) -> None:
        self._rows = rows or []
        self._scalar = scalar

    def scalars(self) -> _ScalarResult:
        return _ScalarResult(self._rows)

    def scalar_one(self) -> object:
        return self._scalar

    def scalar_one_or_none(self) -> object:
        return self._scalar


class _StubAsyncSession:
    """Typed AsyncSession stub exercising SQLAlchemy repository branches without mocks."""

    def __init__(
        self,
        *,
        rows: list[object] | None = None,
        scalar: object = 0,
        fail_on_execute: bool = False,
        fail_on_flush: bool = False,
    ) -> None:
        self.rows = rows or []
        self.scalar = scalar
        self.fail_on_execute = fail_on_execute
        self.fail_on_flush = fail_on_flush
        self.executed: list[object] = []
        self.added: list[object] = []
        self.flush_count = 0

    def add(self, obj: object) -> None:
        self.added.append(obj)

    async def execute(self, stmt: object) -> _ExecuteResult:
        if self.fail_on_execute:
            raise OperationalError("SELECT 1", {}, RuntimeError("db down"))
        self.executed.append(stmt)
        return _ExecuteResult(rows=self.rows, scalar=self.scalar)

    async def flush(self) -> None:
        if self.fail_on_flush:
            raise OperationalError("INSERT", {}, RuntimeError("db down"))
        self.flush_count += 1


class _StubSessionProvider:
    """Minimal SessionProviderPort stub for testing DatabaseProvider-backed repositories."""

    def __init__(self, session: _StubAsyncSession) -> None:
        self._session = session

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        yield cast("AsyncSession", self._session)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        yield cast("AsyncSession", self._session)

    @asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        yield cast("AsyncSession", self._session)


def _sample_link(
    *,
    trace_id: str = "ig_trc_abc123",
    entity_key: str = "consumers",
    record_id: str = "ig_cns_001",
    status: str = "ACTIVE",
) -> TraceRecordLink:
    return TraceRecordLink.create(
        trace_id=trace_id,
        entity_key=entity_key,
        record_id=record_id,
        display_key="ACCT-0001",
        secondary_key="RESIDENTIAL",
        summary="Residential account",
        status=status,
        delivery_status="SYNCED",
        created_at_utc=datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC),
    )


@pytest.mark.unit
def test_trace_record_link_create_normalizes_fields() -> None:
    ts = datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC)
    link = TraceRecordLink.create(
        trace_id="  ig_trc_abc123  ",
        entity_key="  consumers  ",
        record_id="  ig_cns_001  ",
        display_key="   ",
        secondary_key="  RESIDENTIAL  ",
        summary="  Residential account  ",
        status="  ACTIVE  ",
        delivery_status="  DELIVERED  ",
        link_id="  ig_trl_fixed  ",
        created_at_utc=ts,
    )
    assert link.id == "ig_trl_fixed"
    assert link.trace_id == "ig_trc_abc123"
    assert link.entity_key == "consumers"
    assert link.record_id == "ig_cns_001"
    assert link.display_key == "ig_cns_001"
    assert link.secondary_key == "RESIDENTIAL"
    assert link.summary == "Residential account"
    assert link.status == "ACTIVE"
    assert link.delivery_status == "DELIVERED"
    assert link.created_at_utc == ts

    auto_link = _sample_link()
    assert auto_link.id.startswith(f"{TRACE_RECORD_LINK_ID_PREFIX}_")


@pytest.mark.unit
def test_trace_record_link_rejects_empty_trace_id() -> None:
    with pytest.raises(ValueError, match="trace_id"):
        TraceRecordLink.create(
            trace_id="   ",
            entity_key="consumers",
            record_id="ig_cns_001",
            display_key="ACCT-0001",
            created_at_utc=datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC),
        )


@pytest.mark.unit
def test_trace_record_link_rejects_empty_entity_key() -> None:
    with pytest.raises(ValueError, match="entity_key"):
        TraceRecordLink.create(
            trace_id="ig_trc_abc123",
            entity_key="",
            record_id="ig_cns_001",
            display_key="ACCT-0001",
            created_at_utc=datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC),
        )


@pytest.mark.unit
def test_trace_record_link_rejects_naive_timestamp() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        TraceRecordLink.create(
            trace_id="ig_trc_abc123",
            entity_key="consumers",
            record_id="ig_cns_001",
            display_key="ACCT-0001",
            created_at_utc=datetime(2026, 12, 27, 14, 0, 0),
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_link_repo_bulk_upsert_deduplicates_keys() -> None:
    session = _StubAsyncSession()
    repo = SqlAlchemyTraceRecordLinkRepository(cast("AsyncSession", session))
    empty_res = await repo.bulk_upsert(())
    assert empty_res.is_ok
    assert empty_res.unwrap() == 0
    assert not session.executed

    res = await repo.bulk_upsert((_sample_link(status="PENDING"), _sample_link(status="ACTIVE")))
    assert res.is_ok
    assert res.unwrap() == 1
    assert len(session.executed) == 1
    assert session.flush_count == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_link_repo_bulk_upsert_maps_db_error() -> None:
    session = _StubAsyncSession(fail_on_execute=True)
    repo = SqlAlchemyTraceRecordLinkRepository(cast("AsyncSession", session))
    res = await repo.bulk_upsert((_sample_link(),))
    assert res.is_err
    assert res.unwrap_err().code == "TRACE_RECORD_LINKS_STORE_ERROR"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_link_repo_queries_handle_blank_filters() -> None:
    ts = datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC)
    orm_row = TraceRecordLinkRecord(
        id="ig_trl_row_1",
        trace_id="ig_trc_1",
        entity_key="consumers",
        record_id="ig_cns_1",
        display_key="ACCT-1",
        secondary_key="RESIDENTIAL",
        summary="Active",
        status="ACTIVE",
        delivery_status="SYNCED",
        created_at_utc=ts,
    )
    mapped = trace_record_link_to_domain(orm_row)
    assert mapped.record_id == "ig_cns_1"

    session = _StubAsyncSession(rows=[orm_row], scalar=3)
    repo = SqlAlchemyTraceRecordLinkRepository(cast("AsyncSession", session))
    assert await repo.list_by_trace_id("   ") == []
    assert await repo.count_by_trace_id("   ") == 0
    assert await repo.list_by_record("", "ig_cns_1") == []

    assert len(await repo.list_by_trace_id("ig_trc_1", limit=10, offset=0)) == 1
    assert await repo.count_by_trace_id("ig_trc_1") == 3
    assert len(await repo.list_by_record("consumers", "ig_cns_1", limit=5)) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_database_provider_record_link_repo_delegates_operations() -> None:
    session = _StubAsyncSession(rows=[], scalar=2)
    provider = cast("SessionProviderPort", _StubSessionProvider(session))
    repo = DatabaseProviderTraceRecordLinkRepository(provider)

    assert (await repo.bulk_upsert(())).unwrap() == 0
    assert (await repo.bulk_upsert((_sample_link(),))).unwrap() == 1
    assert await repo.list_by_trace_id("ig_trc_1") == []
    assert await repo.count_by_trace_id("ig_trc_1") == 2
    assert await repo.list_by_record("consumers", "ig_cns_1") == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_database_provider_trace_repo_delegates_operations() -> None:
    session = _StubAsyncSession(rows=[], scalar=None)
    provider = cast("SessionProviderPort", _StubSessionProvider(session))
    repo = DatabaseProviderTraceRepository(provider)
    evt = TraceEvent(id="ig_tev_dp_1", trace_id="ig_trc_dp", event_type="STARTED", actor="worker")

    assert (await repo.save_trace_event(evt)).is_ok
    await repo.save_all_trace_events(())
    await repo.save_all_trace_events((evt,))
    assert await repo.list_trace_events("ig_trc_dp") == []
    assert await repo.list_trace_events_by_trace_ids(("ig_trc_dp",)) == {}
    assert await repo.resolve_root_trace_id("ig_trc_dp") == "ig_trc_dp"
    assert await repo.get_trace_lineage("ig_trc_dp") == []
    assert await repo.find_traces_by_correlation_id("corr-1") == []
    assert await repo.list_recent_traces(limit=10) == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_trace_repo_save_trace_event_maps_db_error() -> None:
    session = _StubAsyncSession(fail_on_flush=True)
    repo = SqlAlchemyTraceRepository(cast("AsyncSession", session))
    evt = TraceEvent(id="ig_tev_err", trace_id="ig_trc_err", event_type="FAILED", actor="worker")
    res = await repo.save_trace_event(evt)
    assert res.is_err
    assert res.unwrap_err().code == "TRACE_EVENT_STORE_ERROR"
