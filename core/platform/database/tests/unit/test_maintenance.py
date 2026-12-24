"""SRP unit tests for operational database maintenance runner and PG16 leaf truncate guards."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime

import pytest
from sqlalchemy.sql.elements import TextClause

from database import (
    DEFAULT_PARTITIONED_TABLES,
    MAX_PG_IDENTIFIER_LENGTH,
    AsyncSqlExecutorPort,
    build_attach_no_truncate_trigger_sql,
    run_database_maintenance,
)


class _FakeResult:
    def first(self) -> object:
        return None

    def all(self) -> list[tuple[int]]:
        return []


class _RecordingMaintenanceSession:
    def __init__(self) -> None:
        self.executed_sql: list[str] = []

    async def execute(
        self,
        statement: TextClause,
        params: Mapping[str, object] | None = None,
    ) -> _FakeResult:
        self.executed_sql.append(str(statement))
        return _FakeResult()


class _RecordingDbProvider:
    def __init__(self) -> None:
        self.session_obj = _RecordingMaintenanceSession()

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSqlExecutorPort]:
        yield self.session_obj


@pytest.mark.unit
def test_build_attach_no_truncate_trigger_sql_targets_leaf_partition() -> None:
    sql = build_attach_no_truncate_trigger_sql("audit_log_p202612", "prevent_audit_log_mutation")
    assert 'BEFORE TRUNCATE ON "public"."audit_log_p202612"' in sql
    assert 'EXECUTE FUNCTION "public"."prevent_audit_log_mutation"()' in sql

    long_sql = build_attach_no_truncate_trigger_sql("a" * 60, "prevent_audit_log_mutation")
    start = long_sql.index('CREATE TRIGGER "') + len('CREATE TRIGGER "')
    end = long_sql.index('"', start)
    assert len(long_sql[start:end]) <= MAX_PG_IDENTIFIER_LENGTH


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_database_maintenance_executes_partitions_with_retention() -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    provider = _RecordingDbProvider()

    report = await run_database_maintenance(
        provider,
        periods_ahead=1,
        clock=lambda: now,
    )
    assert [r.parent_table for r in report.partition_reports] == [
        spec.table_name for spec in DEFAULT_PARTITIONED_TABLES
    ]
    assert len(report.retention_summaries) == 4
    assert any(
        'BEFORE TRUNCATE ON "public"."audit_log_p202612"' in sql
        for sql in provider.session_obj.executed_sql
    )
    assert any(
        'BEFORE TRUNCATE ON "public"."audit_log_default"' in sql
        for sql in provider.session_obj.executed_sql
    )
    assert any("FOR UPDATE SKIP LOCKED" in sql for sql in provider.session_obj.executed_sql)
