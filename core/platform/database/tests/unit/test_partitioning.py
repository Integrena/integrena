"""SRP unit tests for PostgreSQL 16 declarative time-range partitioning engine."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

import pytest
from sqlalchemy.sql.elements import TextClause

from database import (
    MAX_PG_IDENTIFIER_LENGTH,
    PartitionCadence,
    PartitionDetachStatus,
    build_create_default_partition_sql,
    build_create_partition_sql,
    build_detach_partition_sql,
    compute_partition_window,
    detach_partition,
    ensure_time_partitions,
    format_partition_name,
    generate_partition_windows,
)


class _StubResult:
    def __init__(self, row: tuple[int] | None = None) -> None:
        self._row = row

    def first(self) -> tuple[int] | None:
        return self._row

    def all(self) -> list[tuple[int]]:
        return [self._row] if self._row is not None else []


class _StubAsyncExecutor:
    def __init__(self, *, partition_exists: bool = True) -> None:
        self.executed_sql: list[str] = []
        self.partition_exists = partition_exists

    async def execute(
        self,
        statement: TextClause,
        params: Mapping[str, object] | None = None,
    ) -> _StubResult:
        sql = str(statement)
        self.executed_sql.append(sql)
        if "FROM pg_inherits" in sql:
            return _StubResult((1,) if self.partition_exists else None)
        return _StubResult(None)


@pytest.mark.unit
def test_partition_windows_compute_across_cadences() -> None:
    anchor = datetime(2026, 12, 24, 15, 30, tzinfo=UTC)

    monthly = compute_partition_window("audit_log", PartitionCadence.MONTHLY, anchor)
    assert monthly.partition_name == "audit_log_p202612"
    assert monthly.start_utc == datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    assert monthly.end_utc == datetime(2027, 1, 1, 0, 0, tzinfo=UTC)

    weekly = compute_partition_window("trace_events", PartitionCadence.WEEKLY, anchor)
    assert weekly.partition_name == "trace_events_p2026w52"
    assert weekly.start_utc == datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    assert weekly.end_utc == datetime(2026, 12, 28, 0, 0, tzinfo=UTC)

    daily = compute_partition_window("trace_events", PartitionCadence.DAILY, anchor)
    assert daily.partition_name == "trace_events_p20261224"
    assert daily.start_utc == datetime(2026, 12, 24, 0, 0, tzinfo=UTC)
    assert daily.end_utc == datetime(2026, 12, 25, 0, 0, tzinfo=UTC)

    windows = generate_partition_windows(
        "audit_log",
        PartitionCadence.MONTHLY,
        anchor,
        periods_back=1,
        periods_ahead=2,
    )
    assert [w.partition_name for w in windows] == [
        "audit_log_p202611",
        "audit_log_p202612",
        "audit_log_p202701",
        "audit_log_p202702",
    ]


@pytest.mark.unit
def test_format_partition_name_enforces_identifier_bounds() -> None:
    long_table = "a" * 60
    name = format_partition_name(
        long_table,
        PartitionCadence.DAILY,
        datetime(2026, 12, 24, tzinfo=UTC),
    )
    assert len(name) <= MAX_PG_IDENTIFIER_LENGTH
    assert name.endswith("_p20261224")

    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        compute_partition_window(
            "audit_log; DROP TABLE users",
            PartitionCadence.MONTHLY,
            datetime(2026, 12, 24, tzinfo=UTC),
        )
    with pytest.raises(ValueError, match="timezone-aware"):
        compute_partition_window("audit_log", PartitionCadence.MONTHLY, datetime(2026, 12, 24))
    with pytest.raises(ValueError, match="periods_back"):
        generate_partition_windows(
            "audit_log",
            PartitionCadence.MONTHLY,
            datetime(2026, 12, 24, tzinfo=UTC),
            periods_back=-1,
        )
    with pytest.raises(ValueError, match="periods_ahead"):
        generate_partition_windows(
            "audit_log",
            PartitionCadence.MONTHLY,
            datetime(2026, 12, 24, tzinfo=UTC),
            periods_ahead=-1,
        )


@pytest.mark.unit
def test_partition_ddl_builders_emit_valid_idempotent_pg16_sql() -> None:
    window = compute_partition_window(
        "audit_log", PartitionCadence.MONTHLY, datetime(2026, 12, 15, tzinfo=UTC)
    )
    create_sql = build_create_partition_sql(window)
    assert 'CREATE TABLE IF NOT EXISTS "public"."audit_log_p202612"' in create_sql
    assert 'PARTITION OF "public"."audit_log"' in create_sql
    assert (
        "FOR VALUES FROM ('2026-12-01T00:00:00+00:00') TO ('2027-01-01T00:00:00+00:00')"
        in create_sql
    )

    default_sql = build_create_default_partition_sql("audit_log")
    assert default_sql == (
        'CREATE TABLE IF NOT EXISTS "public"."audit_log_default" '
        'PARTITION OF "public"."audit_log" DEFAULT'
    )

    detach_conc = build_detach_partition_sql("audit_log", "audit_log_p202501", concurrently=True)
    assert detach_conc == (
        'ALTER TABLE "public"."audit_log" DETACH PARTITION "public"."audit_log_p202501" CONCURRENTLY'
    )
    detach_sync = build_detach_partition_sql("audit_log", "audit_log_p202501", concurrently=False)
    assert not detach_sync.endswith("CONCURRENTLY")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ensure_time_partitions_creates_windows_with_default() -> None:
    anchor = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    executor = _StubAsyncExecutor(partition_exists=True)

    report = await ensure_time_partitions(
        executor,
        parent_table="trace_events",
        cadence=PartitionCadence.MONTHLY,
        periods_back=0,
        periods_ahead=2,
        clock=lambda: anchor,
    )
    assert report.ensured_partitions == (
        "trace_events_p202612",
        "trace_events_p202701",
        "trace_events_p202702",
    )
    assert report.default_partition == "trace_events_default"
    assert len(executor.executed_sql) == 4


@pytest.mark.unit
@pytest.mark.asyncio
async def test_detach_partition_reports_detached_or_not_found() -> None:
    executor = _StubAsyncExecutor(partition_exists=True)
    status = await detach_partition(
        executor,
        parent_table="trace_events",
        partition_name="trace_events_p202501",
    )
    assert status is PartitionDetachStatus.DETACHED

    missing_exec = _StubAsyncExecutor(partition_exists=False)
    missing = await detach_partition(
        missing_exec,
        parent_table="trace_events",
        partition_name="trace_events_p202001",
    )
    assert missing is PartitionDetachStatus.NOT_FOUND
