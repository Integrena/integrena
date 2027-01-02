"""SRP unit tests for operational database maintenance runner and PG16 leaf truncate guards."""

from __future__ import annotations

import contextlib
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime

import pytest
from sqlalchemy.sql.elements import TextClause

from database import (
    DEFAULT_PARTITIONED_TABLES,
    DEFAULT_PLATFORM_RETENTION_POLICIES,
    MAX_PG_IDENTIFIER_LENGTH,
    AsyncSqlExecutorPort,
    DatabaseConfigurationError,
    build_attach_no_truncate_trigger_sql,
)
from database.maintenance import (
    build_maintenance_provider_from_env,
    parse_maintenance_engine_options,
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
    assert [r.table_name for r in report.retention_summaries] == [
        p.table_name for p in DEFAULT_PLATFORM_RETENTION_POLICIES
    ]
    assert any(
        'BEFORE TRUNCATE ON "public"."audit_log_p202612"' in sql
        for sql in provider.session_obj.executed_sql
    )
    assert any(
        'BEFORE TRUNCATE ON "public"."audit_log_default"' in sql
        for sql in provider.session_obj.executed_sql
    )
    assert any("FOR UPDATE SKIP LOCKED" in sql for sql in provider.session_obj.executed_sql)


@pytest.mark.unit
def test_parse_maintenance_engine_options_honors_pgbouncer_env_guardrails() -> None:
    opts = parse_maintenance_engine_options(
        {
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@pgbouncer:5432/integrena",
            "INTEGRENA_DB_STATEMENT_CACHE_SIZE": "0",
            "INTEGRENA_DB_POOL_RECYCLE_SECONDS": "900",
            "INTEGRENA_DB_POOL_TIMEOUT_SECONDS": "15",
            "INTEGRENA_DB_COMMAND_TIMEOUT_SECONDS": "120",
        }
    )

    assert opts.pool_size == 2
    assert opts.max_overflow == 0
    assert opts.statement_cache_size == 0
    assert opts.pool_recycle == 900
    assert opts.pool_timeout == 15.0
    assert opts.command_timeout_seconds == 120.0


@pytest.mark.unit
def test_parse_maintenance_engine_options_auto_disables_cache_in_multi_tenant() -> None:
    opts = parse_maintenance_engine_options(
        {
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@pgbouncer:5432/shard",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
        }
    )
    assert opts.statement_cache_size == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_maintenance_provider_applies_bounded_pool_from_env() -> None:
    provider = build_maintenance_provider_from_env(
        {
            "INTEGRENA_DATABASE_URL": "postgresql://integrena:local@localhost:5432/integrena",
            "INTEGRENA_DB_STATEMENT_CACHE_SIZE": "0",
            "INTEGRENA_DB_POOL_RECYCLE_SECONDS": "900",
        }
    )
    try:
        assert provider.engine.pool._recycle == 900
    finally:
        await provider.close()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("env_overrides",),
    [
        ({"INTEGRENA_DB_STATEMENT_CACHE_SIZE": "-1"},),
        ({"INTEGRENA_DB_STATEMENT_CACHE_SIZE": "abc"},),
        ({"INTEGRENA_DB_COMMAND_TIMEOUT_SECONDS": "0"},),
    ],
)
def test_parse_maintenance_engine_options_rejects_invalid_env_values(
    env_overrides: dict[str, str],
) -> None:
    env = {"INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/integrena"}
    env.update(env_overrides)
    with pytest.raises(DatabaseConfigurationError):
        parse_maintenance_engine_options(env)


@pytest.mark.unit
def test_database_package_import_does_not_eagerly_load_maintenance_cli() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-W",
            "error::RuntimeWarning",
            "-c",
            "import sys, database; assert 'database.maintenance' not in sys.modules",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert proc.returncode == 0, proc.stderr
