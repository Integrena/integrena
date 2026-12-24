"""Operational PostgreSQL maintenance runner (partition pre-creation + chunked retention).

Executable by Kubernetes CronJobs or scheduled Temporal activities via:
    python -m database.maintenance
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final

import structlog

from config import (
    ENV_DATABASE_URL,
    ENV_DB_COMMAND_TIMEOUT_SECONDS,
    ENV_DB_POOL_RECYCLE_SECONDS,
    ENV_DB_POOL_TIMEOUT_SECONDS,
    ENV_TENANCY_MODE,
    TenancyMode,
    parse_positive_int,
    parse_statement_cache_size,
)
from database.base import utc_now
from database.constants import (
    DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
    DEFAULT_DB_POOL_RECYCLE_SECONDS,
    DEFAULT_DB_POOL_TIMEOUT_SECONDS,
)
from database.exceptions import DatabaseConfigurationError
from database.partitioning import (
    DEFAULT_PARTITIONED_TABLES,
    PartitionedTableSpec,
    PartitionMaintenanceReport,
    ensure_time_partitions,
)
from database.ports import SessionProviderPort, TransactionalSqlProviderPort
from database.provider import DatabaseProvider
from database.retention import (
    DEFAULT_PLATFORM_RETENTION_POLICIES,
    RetentionPolicy,
    RetentionRunSummary,
    SqlAlchemyTableRetentionService,
)

logger = structlog.get_logger(__name__)

_MAINTENANCE_POOL_SIZE: Final[int] = 2
_MAINTENANCE_MAX_OVERFLOW: Final[int] = 0


@dataclass(frozen=True, slots=True)
class DatabaseMaintenanceReport:
    """Combined receipt for one scheduled partition + retention maintenance sweep."""

    partition_reports: tuple[PartitionMaintenanceReport, ...]
    retention_summaries: tuple[RetentionRunSummary, ...]


@dataclass(frozen=True, slots=True)
class MaintenanceEngineOptions:
    """Parsed, bounded PostgreSQL engine options for the scheduled maintenance CLI."""

    database_url: str
    pool_size: int
    max_overflow: int
    pool_recycle: int
    pool_timeout: float
    statement_cache_size: int | None
    command_timeout_seconds: float


async def run_database_maintenance(
    db_provider: SessionProviderPort | TransactionalSqlProviderPort,
    *,
    partitioned_tables: Sequence[PartitionedTableSpec] = DEFAULT_PARTITIONED_TABLES,
    retention_policies: Sequence[RetentionPolicy] = DEFAULT_PLATFORM_RETENTION_POLICIES,
    periods_ahead: int = 3,
    clock: Callable[[], datetime] = utc_now,
) -> DatabaseMaintenanceReport:
    """Ensure future partitions for range-partitioned tables and prune expired ledger rows."""
    partition_reports: list[PartitionMaintenanceReport] = []
    for spec in partitioned_tables:
        async with db_provider.transaction() as session:
            report = await ensure_time_partitions(
                session,
                parent_table=spec.table_name,
                cadence=spec.cadence,
                periods_back=0,
                periods_ahead=periods_ahead,
                no_truncate_trigger_fn=spec.no_truncate_trigger_fn,
                clock=clock,
            )
            partition_reports.append(report)

    retention_service = SqlAlchemyTableRetentionService(db_provider, clock=clock)
    retention_summaries = await retention_service.purge_all(retention_policies)

    logger.info(
        "database_maintenance_sweep_completed",
        partitioned_table_count=len(partition_reports),
        retention_table_count=len(retention_summaries),
        total_rows_deleted=sum(s.rows_deleted for s in retention_summaries),
    )
    return DatabaseMaintenanceReport(
        partition_reports=tuple(partition_reports),
        retention_summaries=retention_summaries,
    )


def parse_maintenance_engine_options(
    environ: Mapping[str, str] | None = None,
) -> MaintenanceEngineOptions:
    """Parse bounded, PgBouncer-safe DB engine options using canonical Layer-1 config parsers."""
    env_map = os.environ if environ is None else environ
    database_url = env_map.get(ENV_DATABASE_URL, "").strip()
    is_multi_tenant = (
        env_map.get(ENV_TENANCY_MODE, "").strip().lower() == TenancyMode.MULTI_TENANT.value
    )
    try:
        statement_cache_size = parse_statement_cache_size(env_map, is_multi_tenant=is_multi_tenant)
        pool_recycle = parse_positive_int(
            env_map, ENV_DB_POOL_RECYCLE_SECONDS, default=DEFAULT_DB_POOL_RECYCLE_SECONDS
        )
        pool_timeout = float(
            parse_positive_int(
                env_map, ENV_DB_POOL_TIMEOUT_SECONDS, default=int(DEFAULT_DB_POOL_TIMEOUT_SECONDS)
            )
        )
        command_timeout = float(
            parse_positive_int(
                env_map,
                ENV_DB_COMMAND_TIMEOUT_SECONDS,
                default=int(DEFAULT_DB_COMMAND_TIMEOUT_SECONDS),
            )
        )
    except ValueError as exc:
        raise DatabaseConfigurationError(str(exc)) from exc
    return MaintenanceEngineOptions(
        database_url=database_url,
        pool_size=_MAINTENANCE_POOL_SIZE,
        max_overflow=_MAINTENANCE_MAX_OVERFLOW,
        pool_recycle=pool_recycle,
        pool_timeout=pool_timeout,
        statement_cache_size=statement_cache_size,
        command_timeout_seconds=command_timeout,
    )


def build_maintenance_provider_from_env(
    environ: Mapping[str, str] | None = None,
) -> DatabaseProvider:
    """Build a bounded, PgBouncer-safe DatabaseProvider for the scheduled maintenance CLI."""
    opts = parse_maintenance_engine_options(environ)
    return DatabaseProvider.from_url(
        opts.database_url,
        pool_size=opts.pool_size,
        max_overflow=opts.max_overflow,
        pool_recycle=opts.pool_recycle,
        pool_timeout=opts.pool_timeout,
        statement_cache_size=opts.statement_cache_size,
        command_timeout_seconds=opts.command_timeout_seconds,
    )


async def _run_cli_main() -> None:
    provider = build_maintenance_provider_from_env()
    try:
        await run_database_maintenance(provider)
    finally:
        await provider.close()


if __name__ == "__main__":  # pragma: no cover
    asyncio.run(_run_cli_main())

__all__ = [
    "DatabaseMaintenanceReport",
    "MaintenanceEngineOptions",
    "build_maintenance_provider_from_env",
    "parse_maintenance_engine_options",
    "run_database_maintenance",
]
