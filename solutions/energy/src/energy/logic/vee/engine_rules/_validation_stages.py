"""Pre-VEE Stages 1, 3, and 4: structural/OBIS validation, Decimal scaling, quality & dedup."""

from __future__ import annotations

from decimal import Decimal

import polars as pl

from energy.entities.models import (
    ObisMappingRegistry,
    QualityFlag,
    QuarantineReasonCode,
    ReadingKind,
)
from energy.logic.vee.engine_rules._lookups import (
    CUMULATIVE_PROFILES,
    DEC_18_6_CEILING,
    DEC_38_12,
    DEC_NEG_ONE,
    DEC_POS_ONE,
    DEC_ZERO,
    QUALITY_PRECEDENCE,
    VALID_QUALITY_MAP,
    QuarantineCollector,
    build_obis_lookup_df,
    build_unit_lookup_df,
)
from energy.logic.vee.engine_rules.policy import VeePolicy


def apply_stage1_structural_and_obis(
    raw_df: pl.DataFrame,
    *,
    obis_registry: ObisMappingRegistry,
    vee_policy: VeePolicy,
    quarantine: QuarantineCollector,
) -> pl.DataFrame:
    """Stage 1: Vectorized structural, OBIS, exact Decimal(18, 6) & unit validation."""
    obis_df = build_obis_lookup_df(obis_registry)
    unit_df = build_unit_lookup_df(enable_unit_normalization=vee_policy.enable_unit_normalization)

    s1 = raw_df.with_columns(
        pl.col("meter_serial").str.strip_chars().alias("_serial_clean"),
        pl.when(pl.col("obis_code").is_not_null())
        .then(
            pl.when(pl.col("obis_code").str.strip_chars().str.contains(r"\*"))
            .then(pl.col("obis_code").str.strip_chars())
            .otherwise(pl.col("obis_code").str.strip_chars() + pl.lit("*255"))
        )
        .otherwise(None)
        .alias("_obis_norm"),
        pl.col("raw_value").str.strip_chars().alias("_val_clean"),
    )
    # Exact Decimal(18, 6) parse preserves all 18 billing digits; _val_f64 classifies overflow only
    s1 = s1.with_columns(
        pl.col("_val_clean").cast(pl.Float64, strict=False).alias("_val_f64"),
        pl.col("_val_clean").cast(pl.Decimal(18, 6), strict=False).alias("_raw_dial_dec"),
    ).with_columns(pl.col("_raw_dial_dec").is_not_null().alias("_val_valid"))

    s1 = (
        s1.join(obis_df, on="_obis_norm", how="left")
        .with_columns(
            pl.when(pl.col("unit").is_null() | (pl.col("unit").str.strip_chars() == ""))
            .then(pl.col("_target_unit").str.to_lowercase())
            .otherwise(pl.col("unit").str.strip_chars().str.to_lowercase())
            .alias("_unit_lower"),
            pl.col("_target_unit").str.to_lowercase().alias("_target_unit_lower"),
        )
        .join(unit_df, on=["_unit_lower", "_target_unit_lower"], how="left")
    )

    s1 = s1.with_columns(
        pl.when(pl.col("parse_error_code").is_not_null())
        .then(pl.col("parse_error_code"))
        .when(pl.col("_serial_clean").is_null() | (pl.col("_serial_clean") == ""))
        .then(pl.lit(QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value))
        .when(pl.col("revision") < 0)
        .then(pl.lit(QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value))
        .when(pl.col("_obis_canonical").is_null())
        .then(pl.lit(QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS.value))
        .when(~pl.col("_val_valid"))
        .then(
            pl.when(
                pl.col("_val_f64").is_not_null()
                & pl.col("_val_f64").is_finite()
                & (pl.col("_val_f64").abs() >= 1e12)
            )
            .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
            .otherwise(pl.lit(QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value))
        )
        .when(pl.col("_unit_factor").is_null())
        .then(pl.lit(QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS.value))
        .otherwise(None)
        .alias("_err_code"),
        pl.when(pl.col("parse_error_code").is_not_null())
        .then(pl.col("parse_error_detail").fill_null("Malformed source record."))
        .when(pl.col("_serial_clean").is_null() | (pl.col("_serial_clean") == ""))
        .then(pl.lit("Row is missing meter_serial identifier."))
        .when(pl.col("revision") < 0)
        .then(pl.lit("Negative revision is invalid."))
        .when(pl.col("_obis_canonical").is_null())
        .then(pl.lit("OBIS register code is missing or unregistered."))
        .when(~pl.col("_val_valid"))
        .then(
            pl.when(
                pl.col("_val_f64").is_not_null()
                & pl.col("_val_f64").is_finite()
                & (pl.col("_val_f64").abs() >= 1e12)
            )
            .then(pl.lit("Reading value overflows physical Decimal(18, 6) ceiling."))
            .otherwise(pl.lit("Missing, non-numeric, or non-finite reading value."))
        )
        .when(pl.col("_unit_factor").is_null())
        .then(pl.lit("Unsupported unit for registered OBIS code."))
        .otherwise(None)
        .alias("_err_detail"),
    )

    quarantine.collect(s1.filter(pl.col("_err_code").is_not_null()), "_err_code", "_err_detail")
    return s1.filter(pl.col("_err_code").is_null()).drop(["_err_code", "_err_detail"])


def apply_stage3_scaling_and_quality(
    valid: pl.DataFrame,
    *,
    vee_policy: VeePolicy,
    quarantine: QuarantineCollector,
) -> pl.DataFrame:
    """Stage 3: Exact Decimal(38, 12) scaling, Solar DER / PF sign rules, ceiling & quality rank."""
    valid = (
        valid.with_columns(
            pl.col("_asset_multiplier")
            .fill_null(Decimal("1.000000"))
            .cast(pl.Decimal(18, 6))
            .alias("_multiplier"),
            pl.col("_asset_register_digits").fill_null(5).cast(pl.Int32).alias("_reg_digits"),
            pl.col("_asset_solar").fill_null(False).alias("_is_solar"),
        )
        .with_columns(
            (pl.col("_raw_dial_dec").cast(DEC_38_12) * pl.col("_unit_factor")).alias(
                "_unit_norm_dec"
            ),
        )
        .with_columns(
            (pl.col("_unit_norm_dec") * pl.col("_multiplier").cast(DEC_38_12)).alias("_scaled_dec"),
        )
    )

    ceiling_lit = pl.lit(DEC_18_6_CEILING, dtype=DEC_38_12)
    neg_one_lit = pl.lit(DEC_NEG_ONE, dtype=DEC_38_12)
    pos_one_lit = pl.lit(DEC_POS_ONE, dtype=DEC_38_12)
    zero_lit = pl.lit(DEC_ZERO, dtype=DEC_38_12)
    max_interval_lit = pl.lit(vee_policy.max_interval_value, dtype=DEC_38_12)

    is_cumulative = pl.col("profile_type").is_in(CUMULATIVE_PROFILES)
    is_pf = pl.col("_reading_kind") == ReadingKind.POWER_FACTOR.value
    is_solar_import = (pl.col("_reading_kind") == ReadingKind.ACTIVE_ENERGY_IMPORT.value) & pl.col(
        "_is_solar"
    )

    overflow_expr = (
        pl.col("_scaled_dec").is_null()
        | pl.col("_unit_norm_dec").is_null()
        | (pl.col("_scaled_dec").abs() >= ceiling_lit)
        | (pl.col("_unit_norm_dec").abs() >= ceiling_lit)
    )

    valid = valid.with_columns(
        pl.when(overflow_expr)
        .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
        .when(
            is_pf & ((pl.col("_scaled_dec") < neg_one_lit) | (pl.col("_scaled_dec") > pos_one_lit))
        )
        .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
        .when((~is_pf) & (~is_solar_import) & (pl.col("_scaled_dec") < zero_lit))
        .then(pl.lit(QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value))
        .when((~is_cumulative) & (pl.col("_scaled_dec").abs() > max_interval_lit))
        .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
        .otherwise(None)
        .alias("_err_code"),
        pl.when(overflow_expr)
        .then(pl.lit("Scaled reading value overflows Decimal(18, 6) physical ceiling."))
        .when(
            is_pf & ((pl.col("_scaled_dec") < neg_one_lit) | (pl.col("_scaled_dec") > pos_one_lit))
        )
        .then(pl.lit("Power factor outside physical [-1.0, +1.0] range."))
        .when((~is_pf) & (~is_solar_import) & (pl.col("_scaled_dec") < zero_lit))
        .then(pl.lit("Negative reading on unidirectional or unsigned register."))
        .when((~is_cumulative) & (pl.col("_scaled_dec").abs() > max_interval_lit))
        .then(
            pl.lit(f"Interval reading exceeds physical ceiling ({vee_policy.max_interval_value}).")
        )
        .otherwise(None)
        .alias("_err_detail"),
    )

    quarantine.collect(valid.filter(pl.col("_err_code").is_not_null()), "_err_code", "_err_detail")
    valid = valid.filter(pl.col("_err_code").is_null()).drop(["_err_code", "_err_detail"])
    if valid.is_empty():
        return valid

    # Preserve POWER_FAIL_PARTIAL precedence over DST_AMBIGUOUS_RESOLVED.
    norm_vendor_quality = (
        pl.col("vendor_quality_flag")
        .str.strip_chars()
        .str.to_uppercase()
        .replace_strict(VALID_QUALITY_MAP, default=QualityFlag.RAW_UNVALIDATED.value)
    )
    base_quality = (
        pl.when(
            pl.col("vendor_quality_flag").is_null()
            | (pl.col("vendor_quality_flag").str.strip_chars() == "")
        )
        .then(pl.lit(QualityFlag.VALIDATED.value))
        .otherwise(norm_vendor_quality)
    )
    return valid.with_columns(
        pl.when(
            pl.col("_meas_ambig_resolved") & (base_quality != QualityFlag.POWER_FAIL_PARTIAL.value)
        )
        .then(pl.lit(QualityFlag.DST_AMBIGUOUS_RESOLVED.value))
        .otherwise(base_quality)
        .alias("_quality_flag"),
    ).with_columns(
        pl.col("_quality_flag")
        .replace_strict(QUALITY_PRECEDENCE, default=1)
        .cast(pl.Int32)
        .alias("_quality_rank")
    )


def apply_stage4_deduplicate(valid: pl.DataFrame) -> tuple[pl.DataFrame, int]:
    """Stage 4: Revision + Quality-Precedence deduplication on (serial, profile, OBIS, meas_utc)."""
    before_dedup = valid.height
    deduped = (
        valid.sort(
            by=["revision", "_quality_rank", "_cap_utc", "row_index"],
            descending=[True, True, True, True],
        )
        .unique(
            subset=["_serial_clean", "profile_type", "_obis_canonical", "_meas_utc"],
            keep="first",
            maintain_order=False,
        )
        .sort("row_index")
    )
    return deduped, before_dedup - deduped.height
