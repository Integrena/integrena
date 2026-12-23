"""Vectorized Quarantine loading, schema validation, scope filtering, and RAW_PARSED projection."""

from __future__ import annotations

import asyncio
import hashlib

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import structlog

from energy.domain.models import BatchManifest, QuarantineReasonCode
from energy.domain.vee.engine_rules.policy import BatchAccountingCounts, PreVeeResult
from energy.domain.vee.pipeline._pipeline_shared import extract_unique_meter_serials
from energy.domain.vee.pipeline._reprocess_models import (
    ReprocessDryRunDiff,
    ReprocessMode,
    ReprocessQuarantineCommand,
    ReprocessQuarantineResult,
    SchemaErrorPolicy,
)
from energy.domain.vee.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    RAW_PARSED_SCHEMA,
    SILVER_READINGS_SCHEMA,
    empty_table,
    parquet_bytes_to_table,
)
from seedwork import DomainError, NotFoundError, Result, ValidationError
from storage.ports import ObjectNotFoundError, ObjectStoragePort

logger = structlog.get_logger(__name__)

REQUIRED_QUARANTINE_COLUMNS: frozenset[str] = frozenset(
    {
        "batch_id",
        "bronze_uri",
        "row_index",
        "meter_serial",
        "service_point_code",
        "profile_type",
        "obis_code",
        "raw_captured_at",
        "raw_measured_at",
        "interval_minutes",
        "raw_value",
        "unit",
        "revision",
        "status_word",
        "reading_reason",
        "data_source",
        "voltage_v",
        "vendor_quality_flag",
        "reason_code",
        "reason_detail",
        "raw_byte_offset",
        "raw_byte_length",
    }
)


def validate_quarantine_schema(table: pa.Table) -> DomainError | None:
    """Verify all required Quarantine columns are present before scope filtering."""
    missing = sorted(REQUIRED_QUARANTINE_COLUMNS - set(table.column_names))
    if missing:
        return ValidationError(
            code="INVALID_QUARANTINE_SCHEMA",
            message=f"Quarantine Parquet file is missing required columns: {', '.join(missing)}.",
            remediation_hint="Verify the target URI points to a QUARANTINE_READINGS_SCHEMA Parquet file.",
        )
    return None


def filter_quarantine_scope(
    table: pa.Table,
    *,
    meter_serials: frozenset[str] | None,
    reason_codes: frozenset[QuarantineReasonCode] | None,
) -> pa.Table:
    """Apply surgical single-meter / reason-code filtering via C++ PyArrow Compute."""
    filtered = table
    if filtered.num_rows == 0:
        return filtered
    if meter_serials is not None:
        if not meter_serials:
            return empty_table(filtered.schema)
        serial_set = pa.array(sorted(meter_serials), type=pa.string())
        filtered = filtered.filter(pc.is_in(filtered["meter_serial"], value_set=serial_set))
    if filtered.num_rows == 0:
        return filtered
    if reason_codes is not None:
        if not reason_codes:
            return empty_table(filtered.schema)
        reason_set = pa.array(sorted(rc.value for rc in reason_codes), type=pa.string())
        filtered = filtered.filter(pc.is_in(filtered["reason_code"], value_set=reason_set))
    return filtered


def quarantine_table_to_raw_table(
    quarantine_table: pa.Table,
    *,
    schema_error_policy: SchemaErrorPolicy,
) -> tuple[pa.Table, pl.Series, pl.Series]:
    """Vectorized column-wise projection from QUARANTINE_READINGS_SCHEMA into RAW_PARSED_SCHEMA."""
    if quarantine_table.num_rows == 0:
        return (
            empty_table(RAW_PARSED_SCHEMA),
            pl.Series("_row_bronze_uri", [], dtype=pl.String),
            pl.Series("_row_original_batch_id", [], dtype=pl.String),
        )

    num_rows = quarantine_table.num_rows
    bronze_series_obj = pl.from_arrow(quarantine_table["bronze_uri"].combine_chunks())
    if not isinstance(bronze_series_obj, pl.Series):
        raise TypeError("Expected Polars Series for quarantine bronze_uri column.")
    bronze_uris = bronze_series_obj.cast(pl.String)

    batch_series_obj = pl.from_arrow(quarantine_table["batch_id"].combine_chunks())
    if not isinstance(batch_series_obj, pl.Series):
        raise TypeError("Expected Polars Series for quarantine batch_id column.")
    batch_series = batch_series_obj.cast(pl.String)

    if "original_batch_id" in quarantine_table.column_names:
        orig_obj = pl.from_arrow(quarantine_table["original_batch_id"].combine_chunks())
        if not isinstance(orig_obj, pl.Series):
            raise TypeError("Expected Polars Series for quarantine original_batch_id column.")
        orig_ids = orig_obj.cast(pl.String).fill_null(batch_series)
    else:
        orig_ids = batch_series

    if schema_error_policy is SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS:
        reason_arr = quarantine_table["reason_code"]
        detail_arr = quarantine_table["reason_detail"]
        schema_err_scalar = pa.scalar(
            QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value,
            type=pa.string(),
        )
        is_schema_err = pc.equal(reason_arr, schema_err_scalar)
        null_str = pa.scalar(None, type=pa.string())
        err_codes = pc.if_else(is_schema_err, reason_arr, null_str)
        err_details = pc.if_else(is_schema_err, detail_arr, null_str)
    else:
        err_codes = pa.nulls(num_rows, type=pa.string())
        err_details = pa.nulls(num_rows, type=pa.string())

    raw_table = pa.Table.from_arrays(
        [
            quarantine_table["row_index"],
            quarantine_table["meter_serial"],
            quarantine_table["service_point_code"],
            quarantine_table["profile_type"],
            quarantine_table["obis_code"],
            quarantine_table["raw_captured_at"],
            quarantine_table["raw_measured_at"],
            quarantine_table["interval_minutes"],
            quarantine_table["raw_value"],
            quarantine_table["unit"],
            quarantine_table["revision"],
            quarantine_table["status_word"],
            quarantine_table["reading_reason"],
            quarantine_table["data_source"],
            quarantine_table["voltage_v"],
            quarantine_table["vendor_quality_flag"],
            quarantine_table["raw_byte_offset"],
            quarantine_table["raw_byte_length"],
            err_codes,
            err_details,
        ],
        schema=RAW_PARSED_SCHEMA,
    )
    return raw_table, bronze_uris, orig_ids


def count_reasons_vectorized(quarantine_table: pa.Table) -> dict[str, int]:
    """Count quarantine reason_code buckets via C++ PyArrow value_counts (<=7 distinct keys)."""
    if quarantine_table.num_rows == 0:
        return {}
    vc = pc.value_counts(quarantine_table["reason_code"])
    values_list = vc.field("values").to_pylist()
    counts_list = vc.field("counts").to_pylist()
    counts: dict[str, int] = {}
    for val, cnt in zip(values_list, counts_list, strict=True):
        if val is not None and cnt is not None:
            counts[str(val)] = int(cnt)
    return dict(sorted(counts.items()))


def compute_reprocess_fingerprint(
    *,
    quarantine_uri: str,
    quarantine_sha256: str,
    meter_serials: frozenset[str] | None,
    reason_codes: frozenset[QuarantineReasonCode] | None,
) -> str:
    """Compute a deterministic SHA-256 idempotency fingerprint for a scoped Quarantine reprocess."""
    serial_part = "*" if meter_serials is None else ",".join(sorted(meter_serials))
    reason_part = "*" if reason_codes is None else ",".join(sorted(rc.value for rc in reason_codes))
    composite = f"{quarantine_uri}\x00{quarantine_sha256}\x00{serial_part}\x00{reason_part}"
    return hashlib.sha256(composite.encode("utf-8")).hexdigest()


async def load_and_scope_quarantine(
    storage: ObjectStoragePort,
    command: ReprocessQuarantineCommand,
    *,
    max_decoded_table_bytes: int,
) -> Result[tuple[bytes, str, pa.Table, dict[str, int]], DomainError]:
    """Read, decode within RAM budget, validate, and surgically scope a Quarantine Parquet blob."""
    bytes_res = await storage.get_bytes(command.quarantine_uri)
    if bytes_res.is_err:
        err = bytes_res.unwrap_err()
        if isinstance(err, ObjectNotFoundError):
            return Result.fail(
                NotFoundError(
                    code="QUARANTINE_OBJECT_NOT_FOUND",
                    message=err.message,
                    remediation_hint=err.remediation_hint,
                )
            )
        return Result.fail(err)
    quarantine_bytes = bytes_res.unwrap()
    fingerprint = compute_reprocess_fingerprint(
        quarantine_uri=command.quarantine_uri,
        quarantine_sha256=hashlib.sha256(quarantine_bytes).hexdigest(),
        meter_serials=command.meter_serials,
        reason_codes=command.reason_codes,
    )
    decoded_res = await asyncio.to_thread(
        parquet_bytes_to_table,
        quarantine_bytes,
        max_uncompressed_bytes=max_decoded_table_bytes,
    )
    if decoded_res.is_err:
        return Result.fail(decoded_res.unwrap_err())
    quarantine_table = decoded_res.unwrap()

    schema_err = validate_quarantine_schema(quarantine_table)
    if schema_err is not None:
        return Result.fail(schema_err)
    try:
        scoped = await asyncio.to_thread(
            filter_quarantine_scope,
            quarantine_table,
            meter_serials=command.meter_serials,
            reason_codes=command.reason_codes,
        )
        before_reasons = await asyncio.to_thread(count_reasons_vectorized, scoped)
    except (pa.ArrowException, ValueError, TypeError) as exc:
        logger.exception(
            "quarantine_reprocess_schema_incompatible",
            quarantine_uri=command.quarantine_uri,
        )
        return Result.fail(
            ValidationError(
                code="INVALID_QUARANTINE_SCHEMA",
                message=f"Quarantine Parquet schema is incompatible: {exc}",
                remediation_hint="Verify column types conform to QUARANTINE_READINGS_SCHEMA.",
            )
        )
    return Result.ok((quarantine_bytes, fingerprint, scoped, before_reasons))


async def project_scoped_quarantine_to_raw(
    scoped_table: pa.Table,
    *,
    quarantine_uri: str,
    schema_error_policy: SchemaErrorPolicy,
) -> Result[tuple[pa.Table, pl.Series, pl.Series, frozenset[str]], DomainError]:
    """Convert scoped Quarantine rows to RAW_PARSED_SCHEMA and extract unique meter serials."""
    try:
        raw_table, row_bronze_uris, row_orig_ids = await asyncio.to_thread(
            quarantine_table_to_raw_table,
            scoped_table,
            schema_error_policy=schema_error_policy,
        )
        target_serials = await asyncio.to_thread(extract_unique_meter_serials, raw_table)
    except (pa.ArrowException, pl.exceptions.PolarsError, ValueError, TypeError) as exc:
        logger.exception(
            "quarantine_reprocess_raw_conversion_failed",
            quarantine_uri=quarantine_uri,
        )
        return Result.fail(
            ValidationError(
                code="INVALID_QUARANTINE_SCHEMA",
                message=f"Failed to convert Quarantine table to RAW_PARSED_SCHEMA: {exc}",
                remediation_hint="Verify Quarantine columns conform to QUARANTINE_READINGS_SCHEMA.",
            )
        )
    return Result.ok((raw_table, row_bronze_uris, row_orig_ids, target_serials))


def build_reprocess_replay_result(
    manifest: BatchManifest,
    *,
    mode: ReprocessMode,
    before_reasons: dict[str, int],
) -> ReprocessQuarantineResult:
    """Build an idempotent replay outcome from a previously normalized reprocess BatchManifest."""
    replay_diff = ReprocessDryRunDiff(
        total_quarantined_evaluated=manifest.raw_row_count,
        would_promote_to_silver=0,
        would_remain_quarantined=manifest.quarantined_row_count,
        would_drop_as_duplicate=manifest.duplicate_row_count,
        before_reason_counts=before_reasons,
        after_reason_counts={},
    )
    return ReprocessQuarantineResult(
        reprocess_batch_id=manifest.id,
        mode=mode,
        diff=replay_diff,
        pre_vee=PreVeeResult(
            silver_table=empty_table(SILVER_READINGS_SCHEMA),
            quarantine_table=empty_table(QUARANTINE_READINGS_SCHEMA),
            counts=BatchAccountingCounts(
                raw_row_count=manifest.raw_row_count,
                valid_row_count=manifest.valid_row_count,
                quarantined_row_count=manifest.quarantined_row_count,
                duplicate_row_count=manifest.duplicate_row_count,
            ),
            outage_clusters=(),
            rollover_adjusted_count=0,
        ),
        manifest=manifest,
        remaining_quarantine_uri=manifest.quarantine_uri,
        was_idempotent_replay=True,
    )
