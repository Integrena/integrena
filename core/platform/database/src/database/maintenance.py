"""Operational PostgreSQL maintenance runner (partition pre-creation + chunked retention).

Executable by Kubernetes CronJobs or scheduled Temporal activities via:
    python -m database.maintenance
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime

import structlog

from database.base import utc_now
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


@dataclass(frozen=True, slots=True)
class DatabaseMaintenanceReport:
    """Combined receipt for one scheduled partition + retention maintenance sweep."""

    partition_reports: tuple[PartitionMaintenanceReport, ...]
    retention_summaries: tuple[RetentionRunSummary, ...]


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


async def _run_cli_main() -> None:
    database_url = os.environ.get("INTEGRENA_DATABASE_URL", "").strip()
    provider = DatabaseProvider.from_url(database_url)
    try:
        await run_database_maintenance(provider)
    finally:
        await provider.close()


if __name__ == "__main__":  # pragma: no cover
    asyncio.run(_run_cli_main())

__all__ = [
    "DatabaseMaintenanceReport",
    "run_database_maintenance",
]
