"""Generalized chunked FOR UPDATE SKIP LOCKED PostgreSQL retention cleanup engine."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import text

from database.base import utc_now
from database.bulk_ingestor import validate_sql_identifier
from database.ports import SessionProviderPort, TransactionalSqlProviderPort

logger = structlog.get_logger(__name__)

_FORBIDDEN_PREDICATE_TOKENS: tuple[str, ...] = (";", "--", "/*", "*/")


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    """Declarative retention specification for one operational PostgreSQL table."""

    table_name: str
    timestamp_column: str
    retention_days: int
    terminal_where_sql: str | None = None
    schema_name: str = "public"
    batch_size: int = 1000
    max_batches: int = 500

    def __post_init__(self) -> None:
        validate_sql_identifier(self.table_name)
        validate_sql_identifier(self.timestamp_column)
        validate_sql_identifier(self.schema_name)
        if isinstance(self.retention_days, bool) or self.retention_days <= 0:
            raise ValueError("retention_days must be a positive integer.")
        if isinstance(self.batch_size, bool) or self.batch_size <= 0:
            raise ValueError("batch_size must be a positive integer.")
        if isinstance(self.max_batches, bool) or self.max_batches <= 0:
            raise ValueError("max_batches must be a positive integer.")
        if self.terminal_where_sql is not None:
            cleaned = self.terminal_where_sql.strip()
            if not cleaned:
                raise ValueError("terminal_where_sql must not be blank when provided.")
            if any(tok in cleaned for tok in _FORBIDDEN_PREDICATE_TOKENS):
                raise ValueError(
                    "terminal_where_sql contains forbidden SQL comment/statement syntax."
                )


@dataclass(frozen=True, slots=True)
class RetentionRunSummary:
    """Execution receipt for one table's chunked retention sweep."""

    table_name: str
    rows_deleted: int
    batches_executed: int
    cutoff_utc: datetime


DEFAULT_PLATFORM_RETENTION_POLICIES: tuple[RetentionPolicy, ...] = (
    RetentionPolicy(
        table_name="delivery_ledger",
        timestamp_column="created_at_utc",
        retention_days=90,
        terminal_where_sql="status IN ('DELIVERED', 'FAILED')",
    ),
    RetentionPolicy(
        table_name="raw_event_audit",
        timestamp_column="received_at_utc",
        retention_days=90,
    ),
    RetentionPolicy(
        table_name="sync_runs",
        timestamp_column="started_at_utc",
        retention_days=90,
        terminal_where_sql="status IN ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED')",
    ),
    RetentionPolicy(
        table_name="platform_workflow_correlations",
        timestamp_column="updated_at_utc",
        retention_days=30,
        terminal_where_sql="is_terminal = true",
    ),
    RetentionPolicy(
        table_name="workflow_executions_index",
        timestamp_column="synced_at_utc",
        retention_days=90,
        terminal_where_sql="status <> 'RUNNING'",
    ),
    RetentionPolicy(
        table_name="platform_workflow_links",
        timestamp_column="created_at_utc",
        retention_days=90,
        terminal_where_sql="status NOT IN ('WAITING', 'RUNNING')",
    ),
)


def build_chunked_retention_delete_sql(policy: RetentionPolicy) -> str:
    """Build a bounded, lock-safe ``ctid`` + ``FOR UPDATE SKIP LOCKED`` delete statement."""
    safe_schema = validate_sql_identifier(policy.schema_name)
    safe_table = validate_sql_identifier(policy.table_name)
    safe_ts = validate_sql_identifier(policy.timestamp_column)
    extra_clause = (
        f" AND ({policy.terminal_where_sql.strip()})" if policy.terminal_where_sql else ""
    )
    return (
        f"WITH doomed AS ("
        f' SELECT ctid FROM "{safe_schema}"."{safe_table}"'
        f' WHERE "{safe_ts}" < :cutoff_utc{extra_clause}'
        f' ORDER BY "{safe_ts}" ASC'
        f" LIMIT :batch_size"
        f" FOR UPDATE SKIP LOCKED"
        f") "
        f'DELETE FROM "{safe_schema}"."{safe_table}" AS target '
        f"USING doomed WHERE target.ctid = doomed.ctid "
        f"RETURNING 1"
    )


class SqlAlchemyTableRetentionService:
    """Runs bounded, fresh-transaction chunked retention sweeps without starving OLTP traffic."""

    def __init__(
        self,
        db_provider: SessionProviderPort | TransactionalSqlProviderPort,
        *,
        clock: Callable[[], datetime] = utc_now,
        yield_seconds: float = 0.0,
    ) -> None:
        if isinstance(yield_seconds, bool) or yield_seconds < 0:
            raise ValueError("yield_seconds must be a non-negative number.")
        self._db_provider = db_provider
        self._clock = clock
        self._yield_seconds = yield_seconds

    async def purge_policy(self, policy: RetentionPolicy) -> RetentionRunSummary:
        """Delete expired rows matching ``policy`` in bounded transactions."""
        now_utc = self._clock().astimezone(UTC)
        cutoff_utc = now_utc - timedelta(days=policy.retention_days)
        delete_sql = text(build_chunked_retention_delete_sql(policy))

        total_deleted = 0
        batches_executed = 0
        for _ in range(policy.max_batches):
            async with self._db_provider.transaction() as session:
                result = await session.execute(
                    delete_sql,
                    {"cutoff_utc": cutoff_utc, "batch_size": policy.batch_size},
                )
                deleted_in_batch = len(result.all())
            batches_executed += 1
            total_deleted += deleted_in_batch
            if deleted_in_batch < policy.batch_size:
                break
            if self._yield_seconds > 0:
                await asyncio.sleep(self._yield_seconds)

        logger.info(
            "database_table_retention_completed",
            table_name=policy.table_name,
            retention_days=policy.retention_days,
            cutoff_utc=cutoff_utc.isoformat(),
            rows_deleted=total_deleted,
            batches_executed=batches_executed,
        )
        return RetentionRunSummary(
            table_name=policy.table_name,
            rows_deleted=total_deleted,
            batches_executed=batches_executed,
            cutoff_utc=cutoff_utc,
        )

    async def purge_all(
        self,
        policies: Sequence[RetentionPolicy] = DEFAULT_PLATFORM_RETENTION_POLICIES,
    ) -> tuple[RetentionRunSummary, ...]:
        """Run retention cleanup sequentially across all configured ``policies``."""
        summaries: list[RetentionRunSummary] = []
        for policy in policies:
            summaries.append(await self.purge_policy(policy))
        return tuple(summaries)


__all__ = [
    "DEFAULT_PLATFORM_RETENTION_POLICIES",
    "RetentionPolicy",
    "RetentionRunSummary",
    "SqlAlchemyTableRetentionService",
    "build_chunked_retention_delete_sql",
]
