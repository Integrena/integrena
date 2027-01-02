"""SRP unit tests for generalized chunked FOR UPDATE SKIP LOCKED table retention."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime

import pytest
from sqlalchemy.sql.elements import TextClause

from database import (
    DEFAULT_PLATFORM_RETENTION_POLICIES,
    AsyncSqlExecutorPort,
    RetentionPolicy,
    SqlAlchemyTableRetentionService,
    build_chunked_retention_delete_sql,
)


class _FakeDeleteResult:
    def __init__(self, rowcount: int) -> None:
        self._rows = [(1,) for _ in range(rowcount)]

    def first(self) -> object:
        return self._rows[0] if self._rows else None

    def all(self) -> list[tuple[int]]:
        return self._rows


class _FakeRetentionSession:
    def __init__(self, rowcounts: list[int]) -> None:
        self._rowcounts = rowcounts
        self.calls: list[tuple[str, dict[str, object]]] = []

    async def execute(
        self,
        statement: TextClause,
        params: Mapping[str, object] | None = None,
    ) -> _FakeDeleteResult:
        self.calls.append((str(statement), dict(params or {})))
        count = self._rowcounts.pop(0) if self._rowcounts else 0
        return _FakeDeleteResult(count)


class _FakeDbProvider:
    def __init__(self, rowcounts: list[int]) -> None:
        self.session_obj = _FakeRetentionSession(rowcounts)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSqlExecutorPort]:
        yield self.session_obj


@pytest.mark.unit
def test_retention_policy_rejects_unsafe_configuration() -> None:
    tables = {p.table_name for p in DEFAULT_PLATFORM_RETENTION_POLICIES}
    assert tables == {
        "delivery_ledger",
        "raw_event_audit",
        "sync_runs",
        "platform_workflow_correlations",
        "platform_workflow_links",
        "workflow_executions_index",
    }
    ledger_policy = next(
        p for p in DEFAULT_PLATFORM_RETENTION_POLICIES if p.table_name == "delivery_ledger"
    )
    assert ledger_policy.terminal_where_sql is not None
    assert "IN_FLIGHT" not in ledger_policy.terminal_where_sql

    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        RetentionPolicy(
            table_name="bad;table", timestamp_column="created_at_utc", retention_days=30
        )
    with pytest.raises(ValueError, match="retention_days"):
        RetentionPolicy(table_name="sync_runs", timestamp_column="started_at_utc", retention_days=0)
    with pytest.raises(ValueError, match="batch_size"):
        RetentionPolicy(
            table_name="sync_runs",
            timestamp_column="started_at_utc",
            retention_days=30,
            batch_size=0,
        )
    with pytest.raises(ValueError, match="max_batches"):
        RetentionPolicy(
            table_name="sync_runs",
            timestamp_column="started_at_utc",
            retention_days=30,
            max_batches=0,
        )
    with pytest.raises(ValueError, match="terminal_where_sql"):
        RetentionPolicy(
            table_name="sync_runs",
            timestamp_column="started_at_utc",
            retention_days=30,
            terminal_where_sql="   ",
        )
    with pytest.raises(ValueError, match="forbidden SQL"):
        RetentionPolicy(
            table_name="sync_runs",
            timestamp_column="started_at_utc",
            retention_days=30,
            terminal_where_sql="status = 'FAILED'; DROP TABLE sync_runs",
        )


@pytest.mark.unit
def test_build_chunked_retention_delete_sql_uses_skip_locked() -> None:
    policy = RetentionPolicy(
        table_name="delivery_ledger",
        timestamp_column="created_at_utc",
        retention_days=90,
        terminal_where_sql="status IN ('DELIVERED', 'FAILED')",
    )
    sql = build_chunked_retention_delete_sql(policy)
    assert 'FROM "public"."delivery_ledger"' in sql
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "AND (status IN ('DELIVERED', 'FAILED'))" in sql
    assert "USING doomed WHERE target.ctid = doomed.ctid" in sql


@pytest.mark.unit
@pytest.mark.asyncio
async def test_retention_service_chunks_deletes_until_drained() -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    provider = _FakeDbProvider([100, 100, 42])
    service = SqlAlchemyTableRetentionService(provider, clock=lambda: now, yield_seconds=0.0)
    policy = RetentionPolicy(
        table_name="raw_event_audit",
        timestamp_column="received_at_utc",
        retention_days=90,
        batch_size=100,
        max_batches=10,
    )

    summary = await service.purge_policy(policy)
    assert summary.table_name == "raw_event_audit"
    assert summary.rows_deleted == 242
    assert summary.batches_executed == 3
    assert summary.cutoff_utc == datetime(2026, 9, 25, 12, 0, tzinfo=UTC)

    all_provider = _FakeDbProvider([5, 0])
    all_service = SqlAlchemyTableRetentionService(all_provider, clock=lambda: now)
    summaries = await all_service.purge_all(
        (
            RetentionPolicy(
                table_name="sync_runs",
                timestamp_column="started_at_utc",
                retention_days=30,
                batch_size=50,
            ),
            RetentionPolicy(
                table_name="raw_event_audit",
                timestamp_column="received_at_utc",
                retention_days=30,
                batch_size=50,
            ),
        )
    )
    assert [s.rows_deleted for s in summaries] == [5, 0]

    with pytest.raises(ValueError, match="yield_seconds"):
        SqlAlchemyTableRetentionService(provider, yield_seconds=-1.0)
