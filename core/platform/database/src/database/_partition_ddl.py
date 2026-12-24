"""Pure PostgreSQL 16 declarative partition DDL builders (identifier-validated)."""

from __future__ import annotations

from datetime import UTC, datetime

from database.bulk_ingestor import validate_sql_identifier
from database.constants import MAX_PG_IDENTIFIER_LENGTH
from seedwork import require_aware_utc


def _require_iso_utc(ts: datetime, field_name: str) -> str:
    err = require_aware_utc(ts, field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts.astimezone(UTC).isoformat()


def build_create_partition_sql_from_bounds(
    *,
    parent_table: str,
    partition_name: str,
    start_utc: datetime,
    end_utc: datetime,
    schema_name: str = "public",
) -> str:
    """Build an idempotent ``CREATE TABLE IF NOT EXISTS ... PARTITION OF`` statement."""
    safe_schema = validate_sql_identifier(schema_name)
    safe_parent = validate_sql_identifier(parent_table)
    safe_child = validate_sql_identifier(partition_name)
    start_iso = _require_iso_utc(start_utc, "start_utc")
    end_iso = _require_iso_utc(end_utc, "end_utc")
    return (
        f'CREATE TABLE IF NOT EXISTS "{safe_schema}"."{safe_child}" '
        f'PARTITION OF "{safe_schema}"."{safe_parent}" '
        f"FOR VALUES FROM ('{start_iso}') TO ('{end_iso}')"
    )


def build_create_default_partition_sql(
    parent_table: str,
    *,
    schema_name: str = "public",
) -> str:
    """Build an idempotent ``DEFAULT`` partition statement so out-of-window writes never fail."""
    safe_schema = validate_sql_identifier(schema_name)
    safe_parent = validate_sql_identifier(parent_table)
    suffix = "_default"
    max_prefix = MAX_PG_IDENTIFIER_LENGTH - len(suffix)
    default_name = validate_sql_identifier(f"{safe_parent[:max_prefix]}{suffix}")
    return (
        f'CREATE TABLE IF NOT EXISTS "{safe_schema}"."{default_name}" '
        f'PARTITION OF "{safe_schema}"."{safe_parent}" DEFAULT'
    )


def build_detach_partition_sql(
    parent_table: str,
    partition_name: str,
    *,
    concurrently: bool = True,
    schema_name: str = "public",
) -> str:
    """Build an ``ALTER TABLE ... DETACH PARTITION`` statement (CONCURRENTLY by default)."""
    safe_schema = validate_sql_identifier(schema_name)
    safe_parent = validate_sql_identifier(parent_table)
    safe_child = validate_sql_identifier(partition_name)
    mode = " CONCURRENTLY" if concurrently else ""
    return (
        f'ALTER TABLE "{safe_schema}"."{safe_parent}" '
        f'DETACH PARTITION "{safe_schema}"."{safe_child}"{mode}'
    )


def build_attach_no_truncate_trigger_sql(
    partition_name: str,
    function_name: str,
    *,
    schema_name: str = "public",
) -> str:
    """Build an idempotent PG16 leaf-partition ``BEFORE TRUNCATE`` trigger DDL block.

    PostgreSQL 16 forbids ``BEFORE TRUNCATE`` triggers on partitioned parent tables; attaching
    the guard to every leaf partition (including ``_default``) blocks ``TRUNCATE`` uniformly.
    """
    safe_schema = validate_sql_identifier(schema_name)
    safe_child = validate_sql_identifier(partition_name)
    safe_fn = validate_sql_identifier(function_name)
    suffix = "_no_truncate"
    max_prefix = MAX_PG_IDENTIFIER_LENGTH - len("trg_") - len(suffix)
    trig_name = validate_sql_identifier(f"trg_{safe_child[:max_prefix]}{suffix}")
    return (
        "DO $$ BEGIN "
        "IF NOT EXISTS ("
        f"SELECT 1 FROM pg_trigger WHERE tgname = '{trig_name}' "
        f'AND tgrelid = \'"{safe_schema}"."{safe_child}"\'::regclass'
        ") THEN "
        f'CREATE TRIGGER "{trig_name}" '
        f'BEFORE TRUNCATE ON "{safe_schema}"."{safe_child}" '
        f'FOR EACH STATEMENT EXECUTE FUNCTION "{safe_schema}"."{safe_fn}"(); '
        "END IF; END $$;"
    )


__all__ = [
    "build_attach_no_truncate_trigger_sql",
    "build_create_default_partition_sql",
    "build_create_partition_sql_from_bounds",
    "build_detach_partition_sql",
]
