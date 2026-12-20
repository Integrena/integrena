"""Static lookup tables, Polars Decimal constants, and Quarantine projection helpers for Pre-VEE."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from types import MappingProxyType

import polars as pl

from energy.entities.models import (
    ObisMappingRegistry,
    ProfileType,
    QualityFlag,
    QuarantineReasonCode,
    ReadingKind,
)
from energy.logic.vee.engine_rules.rollover import MAX_REGISTER_DIGITS, MIN_REGISTER_DIGITS

UNIT_CONVERSIONS: tuple[tuple[str, str, Decimal], ...] = (
    ("kwh", "kwh", Decimal("1")),
    ("wh", "kwh", Decimal("0.001")),
    ("mwh", "kwh", Decimal("1000")),
    ("kvah", "kvah", Decimal("1")),
    ("vah", "kvah", Decimal("0.001")),
    ("mvah", "kvah", Decimal("1000")),
    ("kvarh", "kvarh", Decimal("1")),
    ("varh", "kvarh", Decimal("0.001")),
    ("mvarh", "kvarh", Decimal("1000")),
    ("kw", "kw", Decimal("1")),
    ("w", "kw", Decimal("0.001")),
    ("mw", "kw", Decimal("1000")),
    ("kva", "kva", Decimal("1")),
    ("va", "kva", Decimal("0.001")),
    ("mva", "kva", Decimal("1000")),
    ("v", "v", Decimal("1")),
    ("kv", "v", Decimal("1000")),
    ("1", "1", Decimal("1")),
    ("pf", "1", Decimal("1")),
    ("min", "min", Decimal("1")),
    ("s", "min", Decimal("0.016666666667")),
    ("sec", "min", Decimal("0.016666666667")),
    ("h", "min", Decimal("60")),
)

DEC_38_12 = pl.Decimal(38, 12)
DEC_18_6_CEILING = Decimal("1000000000000.000000000000")
DEC_ZERO = Decimal("0.000000000000")
DEC_NEG_ONE = Decimal("-1.000000000000")
DEC_POS_ONE = Decimal("1.000000000000")
DEC_HALF = Decimal("0.500000000000")
DEFAULT_MODULUS_DEC = Decimal("100000.000000000000")

CUMULATIVE_PROFILES: tuple[str, ...] = (
    ProfileType.DAILY_BILLING.value,
    ProfileType.MONTHLY_BILLING.value,
)

CUMULATIVE_ENERGY_KINDS: tuple[str, ...] = (
    ReadingKind.ACTIVE_ENERGY_IMPORT.value,
    ReadingKind.ACTIVE_ENERGY_EXPORT.value,
    ReadingKind.APPARENT_ENERGY_IMPORT.value,
)

INTERVAL_SPIKE_KINDS: tuple[str, ...] = (
    ReadingKind.ACTIVE_ENERGY_IMPORT.value,
    ReadingKind.ACTIVE_ENERGY_EXPORT.value,
    ReadingKind.APPARENT_ENERGY_IMPORT.value,
    ReadingKind.REACTIVE_ENERGY_Q1_Q4.value,
)

VALID_QUALITY_MAP: Mapping[str, str] = MappingProxyType({q.value: q.value for q in QualityFlag})

QUALITY_PRECEDENCE: Mapping[str, int] = MappingProxyType(
    {
        QualityFlag.VALIDATED.value: 5,
        QualityFlag.REGISTER_ROLLOVER_ADJUSTED.value: 5,
        QualityFlag.DST_AMBIGUOUS_RESOLVED.value: 4,
        QualityFlag.POWER_FAIL_PARTIAL.value: 3,
        QualityFlag.ESTIMATED.value: 2,
        QualityFlag.RAW_UNVALIDATED.value: 1,
    }
)

REASON_HINTS: Mapping[str, str] = MappingProxyType(
    {rc.value: rc.remediation_hint for rc in QuarantineReasonCode}
)

QUARANTINE_POLARS_SCHEMA: Mapping[str, pl.DataType] = MappingProxyType(
    {
        "batch_id": pl.String(),
        "original_batch_id": pl.String(),
        "hes_vendor": pl.String(),
        "hes_endpoint_key": pl.String(),
        "bronze_uri": pl.String(),
        "row_index": pl.Int64(),
        "meter_serial": pl.String(),
        "service_point_code": pl.String(),
        "profile_type": pl.String(),
        "obis_code": pl.String(),
        "raw_captured_at": pl.String(),
        "raw_measured_at": pl.String(),
        "interval_minutes": pl.Int32(),
        "raw_value": pl.String(),
        "unit": pl.String(),
        "revision": pl.Int32(),
        "status_word": pl.Int64(),
        "reading_reason": pl.Int32(),
        "data_source": pl.Int32(),
        "voltage_v": pl.Float64(),
        "vendor_quality_flag": pl.String(),
        "reason_code": pl.String(),
        "reason_detail": pl.String(),
        "remediation_hint": pl.String(),
        "raw_byte_offset": pl.Int64(),
        "raw_byte_length": pl.Int32(),
        "quarantined_at_utc": pl.Datetime("us", "UTC"),
    }
)


def build_obis_lookup_df(registry: ObisMappingRegistry) -> pl.DataFrame:
    """Materialize the Open-Closed ObisMappingRegistry into a compact Polars join DataFrame."""
    entries = registry.all_mappings()
    schema = {
        "_obis_norm": pl.String,
        "_obis_canonical": pl.String,
        "_reading_kind": pl.String,
        "_target_unit": pl.String,
        "_tariff_tier": pl.Int32,
    }
    if not entries:
        return pl.DataFrame(schema=schema)
    return pl.DataFrame(
        {
            "_obis_norm": [e.obis_code for e in entries],
            "_obis_canonical": [e.obis_code for e in entries],
            "_reading_kind": [e.reading_kind.value for e in entries],
            "_target_unit": [e.unit for e in entries],
            "_tariff_tier": [e.tariff_tier for e in entries],
        },
        schema=schema,
    )


def build_unit_lookup_df(*, enable_unit_normalization: bool) -> pl.DataFrame:
    """Build exact Decimal(38, 12) unit conversion join table."""
    rows = (
        UNIT_CONVERSIONS
        if enable_unit_normalization
        else tuple(entry for entry in UNIT_CONVERSIONS if entry[0] == entry[1])
    )
    return pl.DataFrame(
        {
            "_unit_lower": [r[0] for r in rows],
            "_target_unit_lower": [r[1] for r in rows],
            "_unit_factor": [r[2] for r in rows],
        },
        schema={
            "_unit_lower": pl.String,
            "_target_unit_lower": pl.String,
            "_unit_factor": DEC_38_12,
        },
    )


def build_modulus_lookup_df() -> pl.DataFrame:
    """Build exact Decimal(38, 12) register dial modulus table (10**digits)."""
    digits = list(range(MIN_REGISTER_DIGITS, MAX_REGISTER_DIGITS + 1))
    return pl.DataFrame(
        {
            "_reg_digits": digits,
            "_dial_modulus": [Decimal(10) ** d for d in digits],
        },
        schema={
            "_reg_digits": pl.Int32,
            "_dial_modulus": DEC_38_12,
        },
    )


def to_quarantine_frame(
    bad_df: pl.DataFrame,
    *,
    batch_id: str,
    original_batch_id: str | None,
    hes_vendor: str,
    hes_endpoint_key: str,
    default_bronze_uri: str,
    now_utc: datetime,
    reason_col: str,
    detail_col: str,
) -> pl.DataFrame:
    """Project rejected Pre-VEE rows into QUARANTINE_POLARS_SCHEMA."""
    if bad_df.is_empty():
        return pl.DataFrame(schema=QUARANTINE_POLARS_SCHEMA)

    bronze_expr = (
        pl.col("_row_bronze_uri").fill_null(default_bronze_uri)
        if "_row_bronze_uri" in bad_df.columns
        else pl.lit(default_bronze_uri, dtype=pl.String)
    )
    orig_batch_expr = (
        pl.col("_row_original_batch_id").fill_null(original_batch_id)
        if "_row_original_batch_id" in bad_df.columns
        else pl.lit(original_batch_id, dtype=pl.String)
    )
    return bad_df.select(
        pl.lit(batch_id, dtype=pl.String).alias("batch_id"),
        orig_batch_expr.cast(pl.String).alias("original_batch_id"),
        pl.lit(hes_vendor, dtype=pl.String).alias("hes_vendor"),
        pl.lit(hes_endpoint_key, dtype=pl.String).alias("hes_endpoint_key"),
        bronze_expr.cast(pl.String).alias("bronze_uri"),
        pl.col("row_index").cast(pl.Int64),
        pl.col("meter_serial").cast(pl.String),
        pl.col("service_point_code").cast(pl.String),
        pl.col("profile_type").cast(pl.String),
        pl.col("obis_code").cast(pl.String),
        pl.col("raw_captured_at").cast(pl.String),
        pl.col("raw_measured_at").cast(pl.String),
        pl.col("interval_minutes").cast(pl.Int32),
        pl.col("raw_value").cast(pl.String),
        pl.col("unit").cast(pl.String),
        pl.col("revision").cast(pl.Int32),
        pl.col("status_word").cast(pl.Int64),
        pl.col("reading_reason").cast(pl.Int32),
        pl.col("data_source").cast(pl.Int32),
        pl.col("voltage_v").cast(pl.Float64),
        pl.col("vendor_quality_flag").cast(pl.String),
        pl.col(reason_col).cast(pl.String).alias("reason_code"),
        pl.col(detail_col).cast(pl.String).alias("reason_detail"),
        pl.col(reason_col)
        .replace_strict(
            REASON_HINTS, default=QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.remediation_hint
        )
        .cast(pl.String)
        .alias("remediation_hint"),
        pl.col("raw_byte_offset").cast(pl.Int64),
        pl.col("raw_byte_length").cast(pl.Int32),
        pl.lit(now_utc, dtype=pl.Datetime("us", "UTC")).alias("quarantined_at_utc"),
    )


class QuarantineCollector:
    """Accumulates quarantined Polars frames across Pre-VEE stages with shared batch context."""

    def __init__(
        self,
        *,
        batch_id: str,
        original_batch_id: str | None,
        hes_vendor: str,
        hes_endpoint_key: str,
        default_bronze_uri: str,
        now_utc: datetime,
    ) -> None:
        self._batch_id = batch_id
        self._original_batch_id = original_batch_id
        self._hes_vendor = hes_vendor
        self._hes_endpoint_key = hes_endpoint_key
        self._default_bronze_uri = default_bronze_uri
        self._now_utc = now_utc
        self.frames: list[pl.DataFrame] = []

    def collect(self, df_bad: pl.DataFrame, reason_col: str, detail_col: str) -> None:
        if not df_bad.is_empty():
            self.frames.append(
                to_quarantine_frame(
                    df_bad,
                    batch_id=self._batch_id,
                    original_batch_id=self._original_batch_id,
                    hes_vendor=self._hes_vendor,
                    hes_endpoint_key=self._hes_endpoint_key,
                    default_bronze_uri=self._default_bronze_uri,
                    now_utc=self._now_utc,
                    reason_col=reason_col,
                    detail_col=detail_col,
                )
            )
