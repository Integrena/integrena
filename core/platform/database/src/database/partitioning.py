"""Declarative PostgreSQL 16 time-range partition planner and lifecycle manager."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from database._partition_ddl import (
    build_attach_no_truncate_trigger_sql,
    build_create_default_partition_sql,
    build_create_partition_sql_from_bounds,
    build_detach_partition_sql,
)
from database.base import utc_now
from database.bulk_ingestor import validate_sql_identifier
from database.constants import MAX_PG_IDENTIFIER_LENGTH, PartitionCadence, PartitionDetachStatus
from database.ports import AsyncSqlExecutorPort
from seedwork import require_aware_utc

logger = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class PartitionedTableSpec:
    """Declarative metadata for one range-partitioned PostgreSQL parent table."""

    table_name: str
    cadence: PartitionCadence = PartitionCadence.MONTHLY
    no_truncate_trigger_fn: str | None = None


DEFAULT_PARTITIONED_TABLES: tuple[PartitionedTableSpec, ...] = (
    PartitionedTableSpec(
        table_name="audit_log",
        cadence=PartitionCadence.MONTHLY,
        no_truncate_trigger_fn="prevent_audit_log_mutation",
    ),
    PartitionedTableSpec(
        table_name="trace_events",
        cadence=PartitionCadence.MONTHLY,
    ),
)


@dataclass(frozen=True, slots=True)
class PartitionWindow:
    """One half-open UTC time window ``[start_utc, end_utc)`` for a child partition."""

    parent_table: str
    partition_name: str
    cadence: PartitionCadence
    start_utc: datetime
    end_utc: datetime


@dataclass(frozen=True, slots=True)
class PartitionMaintenanceReport:
    """Summary of partitions ensured on a declarative PostgreSQL parent table."""

    parent_table: str
    cadence: PartitionCadence
    ensured_partitions: tuple[str, ...]
    default_partition: str


def _require_utc(ts: datetime, field_name: str) -> datetime:
    err = require_aware_utc(ts, field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts.astimezone(UTC)


def _floor_to_cadence(ts_utc: datetime, cadence: PartitionCadence) -> datetime:
    if cadence is PartitionCadence.DAILY:
        return datetime(ts_utc.year, ts_utc.month, ts_utc.day, tzinfo=UTC)
    if cadence is PartitionCadence.WEEKLY:
        monday = ts_utc - timedelta(days=ts_utc.weekday())
        return datetime(monday.year, monday.month, monday.day, tzinfo=UTC)
    return datetime(ts_utc.year, ts_utc.month, 1, tzinfo=UTC)


def _step_cadence(start_utc: datetime, cadence: PartitionCadence, steps: int) -> datetime:
    if cadence is PartitionCadence.DAILY:
        return start_utc + timedelta(days=steps)
    if cadence is PartitionCadence.WEEKLY:
        return start_utc + timedelta(days=7 * steps)
    total_months = (start_utc.year * 12 + (start_utc.month - 1)) + steps
    year, zero_month = divmod(total_months, 12)
    return datetime(year, zero_month + 1, 1, tzinfo=UTC)


def format_partition_name(
    parent_table: str,
    cadence: PartitionCadence,
    start_utc: datetime,
) -> str:
    """Build a deterministic, identifier-safe child partition name (<= 63 chars)."""
    safe_parent = validate_sql_identifier(parent_table)
    ts = _require_utc(start_utc, "start_utc")
    if cadence is PartitionCadence.MONTHLY:
        suffix = f"_p{ts.strftime('%Y%m')}"
    elif cadence is PartitionCadence.WEEKLY:
        iso_year, iso_week, _ = ts.isocalendar()
        suffix = f"_p{iso_year}w{iso_week:02d}"
    else:
        suffix = f"_p{ts.strftime('%Y%m%d')}"
    max_prefix = MAX_PG_IDENTIFIER_LENGTH - len(suffix)
    return validate_sql_identifier(f"{safe_parent[:max_prefix]}{suffix}")


def compute_partition_window(
    parent_table: str,
    cadence: PartitionCadence,
    anchor_utc: datetime,
) -> PartitionWindow:
    """Compute the canonical half-open partition window containing ``anchor_utc``."""
    safe_parent = validate_sql_identifier(parent_table)
    start = _floor_to_cadence(_require_utc(anchor_utc, "anchor_utc"), cadence)
    end = _step_cadence(start, cadence, 1)
    return PartitionWindow(
        parent_table=safe_parent,
        partition_name=format_partition_name(safe_parent, cadence, start),
        cadence=cadence,
        start_utc=start,
        end_utc=end,
    )


def generate_partition_windows(
    parent_table: str,
    cadence: PartitionCadence,
    anchor_utc: datetime,
    *,
    periods_back: int = 0,
    periods_ahead: int = 3,
) -> tuple[PartitionWindow, ...]:
    """Generate consecutive partition windows around ``anchor_utc``."""
    if isinstance(periods_back, bool) or periods_back < 0:
        raise ValueError("periods_back must be a non-negative integer.")
    if isinstance(periods_ahead, bool) or periods_ahead < 0:
        raise ValueError("periods_ahead must be a non-negative integer.")
    safe_parent = validate_sql_identifier(parent_table)
    base_start = _floor_to_cadence(_require_utc(anchor_utc, "anchor_utc"), cadence)
    windows: list[PartitionWindow] = []
    for offset in range(-periods_back, periods_ahead + 1):
        start = _step_cadence(base_start, cadence, offset)
        end = _step_cadence(start, cadence, 1)
        windows.append(
            PartitionWindow(
                parent_table=safe_parent,
                partition_name=format_partition_name(safe_parent, cadence, start),
                cadence=cadence,
                start_utc=start,
                end_utc=end,
            )
        )
    return tuple(windows)


def build_create_partition_sql(
    window: PartitionWindow,
    *,
    schema_name: str = "public",
) -> str:
    """Build an idempotent ``CREATE TABLE IF NOT EXISTS ... PARTITION OF`` statement."""
    return build_create_partition_sql_from_bounds(
        parent_table=window.parent_table,
        partition_name=window.partition_name,
        start_utc=window.start_utc,
        end_utc=window.end_utc,
        schema_name=schema_name,
    )


async def ensure_time_partitions(
    executor: AsyncSession | AsyncConnection | AsyncSqlExecutorPort,
    *,
    parent_table: str,
    cadence: PartitionCadence = PartitionCadence.MONTHLY,
    periods_back: int = 0,
    periods_ahead: int = 3,
    schema_name: str = "public",
    no_truncate_trigger_fn: str | None = None,
    clock: Callable[[], datetime] = utc_now,
) -> PartitionMaintenanceReport:
    """Idempotently ensure current/future range partitions plus a ``_default`` safety partition."""
    safe_parent = validate_sql_identifier(parent_table)
    windows = generate_partition_windows(
        safe_parent,
        cadence,
        clock(),
        periods_back=periods_back,
        periods_ahead=periods_ahead,
    )
    for window in windows:
        await executor.execute(text(build_create_partition_sql(window, schema_name=schema_name)))
        if no_truncate_trigger_fn is not None:
            await executor.execute(
                text(
                    build_attach_no_truncate_trigger_sql(
                        window.partition_name,
                        no_truncate_trigger_fn,
                        schema_name=schema_name,
                    )
                )
            )
    default_sql = build_create_default_partition_sql(safe_parent, schema_name=schema_name)
    await executor.execute(text(default_sql))
    default_name = f"{safe_parent[: MAX_PG_IDENTIFIER_LENGTH - len('_default')]}_default"
    if no_truncate_trigger_fn is not None:
        await executor.execute(
            text(
                build_attach_no_truncate_trigger_sql(
                    default_name,
                    no_truncate_trigger_fn,
                    schema_name=schema_name,
                )
            )
        )
    ensured = tuple(w.partition_name for w in windows)
    logger.info(
        "database_time_partitions_ensured",
        parent_table=safe_parent,
        cadence=cadence.value,
        partition_count=len(ensured),
        default_partition=default_name,
    )
    return PartitionMaintenanceReport(
        parent_table=safe_parent,
        cadence=cadence,
        ensured_partitions=ensured,
        default_partition=default_name,
    )


async def detach_partition(
    executor: AsyncSession | AsyncConnection | AsyncSqlExecutorPort,
    *,
    parent_table: str,
    partition_name: str,
    concurrently: bool = True,
    schema_name: str = "public",
) -> PartitionDetachStatus:
    """Detach an attached child partition if present; returns ``NOT_FOUND`` when absent."""
    safe_schema = validate_sql_identifier(schema_name)
    safe_parent = validate_sql_identifier(parent_table)
    safe_child = validate_sql_identifier(partition_name)
    exists_row = (
        await executor.execute(
            text(
                """
                SELECT 1
                FROM pg_inherits i
                JOIN pg_class parent ON parent.oid = i.inhparent
                JOIN pg_class child ON child.oid = i.inhrelid
                JOIN pg_namespace ns ON ns.oid = parent.relnamespace
                WHERE ns.nspname = :schema_name
                  AND parent.relname = :parent_table
                  AND child.relname = :partition_name
                """
            ),
            {
                "schema_name": safe_schema,
                "parent_table": safe_parent,
                "partition_name": safe_child,
            },
        )
    ).first()
    if exists_row is None:
        return PartitionDetachStatus.NOT_FOUND
    sql = build_detach_partition_sql(
        safe_parent,
        safe_child,
        concurrently=concurrently,
        schema_name=safe_schema,
    )
    await executor.execute(text(sql))
    logger.info(
        "database_partition_detached",
        parent_table=safe_parent,
        partition_name=safe_child,
        concurrently=concurrently,
    )
    return PartitionDetachStatus.DETACHED


__all__ = [
    "DEFAULT_PARTITIONED_TABLES",
    "AsyncSqlExecutorPort",
    "PartitionMaintenanceReport",
    "PartitionWindow",
    "PartitionedTableSpec",
    "build_attach_no_truncate_trigger_sql",
    "build_create_default_partition_sql",
    "build_create_partition_sql",
    "build_detach_partition_sql",
    "compute_partition_window",
    "detach_partition",
    "ensure_time_partitions",
    "format_partition_name",
    "generate_partition_windows",
]
