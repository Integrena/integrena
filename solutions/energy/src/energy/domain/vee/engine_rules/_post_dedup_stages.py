"""Pre-VEE Stages 5, 6, and 7: median spike guard, cumulative rollover, and Silver projection."""

from __future__ import annotations

import polars as pl

from energy.domain.models import ProfileType, QualityFlag, QuarantineReasonCode
from energy.domain.vee.engine_rules._lookups import (
    CUMULATIVE_ENERGY_KINDS,
    CUMULATIVE_PROFILES,
    DEC_18_6_CEILING,
    DEC_38_12,
    DEC_HALF,
    DEC_ZERO,
    DEFAULT_MODULUS_DEC,
    INTERVAL_SPIKE_KINDS,
    QuarantineCollector,
    build_modulus_lookup_df,
)
from energy.domain.vee.engine_rules.policy import VeePolicy


def compute_rollover_columns(
    frame: pl.DataFrame,
    *,
    is_cum_energy: pl.Expr,
) -> pl.DataFrame:
    """Compute exact Decimal(38, 12) cumulative rollover deltas partitioned by serial+profile+OBIS."""
    ordered = frame.sort(
        ["_serial_clean", "profile_type", "_obis_canonical", "_meas_utc", "row_index"]
    )
    with_prev = ordered.with_columns(
        pl.when(is_cum_energy)
        .then(
            pl.col("_raw_dial_dec")
            .cast(DEC_38_12)
            .shift(1)
            .over(["_serial_clean", "profile_type", "_obis_canonical"])
        )
        .otherwise(None)
        .alias("_prev_raw_dial"),
    )
    curr_raw = pl.col("_raw_dial_dec").cast(DEC_38_12)
    prev_raw = pl.col("_prev_raw_dial")
    mod = pl.col("_dial_modulus")
    zero_lit = pl.lit(DEC_ZERO, dtype=DEC_38_12)
    half_lit = pl.lit(DEC_HALF, dtype=DEC_38_12)
    scale = pl.col("_unit_factor") * pl.col("_multiplier").cast(DEC_38_12)

    is_drop = is_cum_energy & prev_raw.is_not_null() & (curr_raw < prev_raw)
    wrapped_raw_delta = (mod - prev_raw) + curr_raw
    is_valid_rollover = (
        is_drop
        & (prev_raw >= zero_lit)
        & (curr_raw >= zero_lit)
        & (prev_raw < mod)
        & (curr_raw < mod)
        & (wrapped_raw_delta <= (mod * half_lit))
    )
    is_tamper_anomaly = is_drop & (~is_valid_rollover)

    return with_prev.with_columns(
        is_valid_rollover.alias("_rolled_over"),
        is_tamper_anomaly.alias("_tamper_anomaly"),
        pl.when(is_cum_energy & prev_raw.is_not_null() & (curr_raw >= prev_raw))
        .then((curr_raw - prev_raw) * scale)
        .when(is_valid_rollover)
        .then(wrapped_raw_delta * scale)
        .otherwise(None)
        .alias("_consumption_delta_dec"),
    )


def apply_stage5_spike_guard(
    valid: pl.DataFrame,
    *,
    vee_policy: VeePolicy,
    quarantine: QuarantineCollector,
) -> pl.DataFrame:
    """Stage 5: Vectorized rolling median spike guard for INTERVAL_LOAD energy (post-dedup)."""
    if vee_policy.median_spike_multiplier is None or valid.is_empty():
        return valid

    spike_mult = float(vee_policy.median_spike_multiplier)
    min_med = float(vee_policy.min_median_for_spike_check)
    is_spike_candidate = (pl.col("profile_type") == ProfileType.INTERVAL_LOAD.value) & pl.col(
        "_reading_kind"
    ).is_in(INTERVAL_SPIKE_KINDS)
    scaled_abs_f64 = pl.col("_scaled_dec").cast(pl.Float64).abs()
    valid = (
        valid.with_columns(
            pl.when(is_spike_candidate & (scaled_abs_f64 > 0.0))
            .then(scaled_abs_f64)
            .otherwise(None)
            .alias("_baseline_sample")
        )
        .with_columns(
            pl.col("_baseline_sample")
            .median()
            .over(["_serial_clean", "profile_type", "_obis_canonical"])
            .alias("_grp_median"),
            pl.col("_baseline_sample")
            .count()
            .over(["_serial_clean", "profile_type", "_obis_canonical"])
            .alias("_grp_cnt"),
        )
        .with_columns(
            (
                is_spike_candidate
                & (pl.col("_grp_cnt") >= 3)
                & pl.col("_grp_median").is_not_null()
                & (pl.col("_grp_median") >= min_med)
                & (scaled_abs_f64 > (pl.col("_grp_median") * spike_mult))
            ).alias("_is_spike")
        )
    )

    spike_bad = valid.filter(pl.col("_is_spike")).with_columns(
        pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value).alias("_err_code"),
        pl.lit(
            f"Interval reading exceeds {vee_policy.median_spike_multiplier}x device median."
        ).alias("_err_detail"),
    )
    quarantine.collect(spike_bad, "_err_code", "_err_detail")
    return valid.filter(~pl.col("_is_spike")).drop(
        ["_baseline_sample", "_grp_median", "_grp_cnt", "_is_spike"]
    )


def apply_stage6_rollover(
    valid: pl.DataFrame,
    *,
    vee_policy: VeePolicy,
    quarantine: QuarantineCollector,
) -> tuple[pl.DataFrame, int]:
    """Stage 6: Exact Decimal(38, 12) cumulative register rollover on unscaled raw dial."""
    if not vee_policy.enable_rollover_adjustment:
        return valid.with_columns(pl.lit(None, dtype=DEC_38_12).alias("_consumption_delta_dec")), 0

    ceiling_lit = pl.lit(DEC_18_6_CEILING, dtype=DEC_38_12)
    modulus_df = build_modulus_lookup_df()
    valid = valid.join(modulus_df, on="_reg_digits", how="left").with_columns(
        pl.col("_dial_modulus")
        .fill_null(pl.lit(DEFAULT_MODULUS_DEC, dtype=DEC_38_12))
        .alias("_dial_modulus")
    )
    is_cum_energy = pl.col("profile_type").is_in(CUMULATIVE_PROFILES) & pl.col(
        "_reading_kind"
    ).is_in(CUMULATIVE_ENERGY_KINDS)

    valid = compute_rollover_columns(valid, is_cum_energy=is_cum_energy)
    tamper_bad = valid.filter(pl.col("_tamper_anomaly")).with_columns(
        pl.lit(QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value).alias("_err_code"),
        pl.lit("Cumulative register dial decreased backwards beyond rollover tolerance.").alias(
            "_err_detail"
        ),
    )
    quarantine.collect(tamper_bad, "_err_code", "_err_detail")
    had_tamper = not tamper_bad.is_empty()
    valid = valid.filter(~pl.col("_tamper_anomaly"))

    if had_tamper and not valid.is_empty():
        valid = compute_rollover_columns(
            valid.drop(
                [
                    "_prev_raw_dial",
                    "_rolled_over",
                    "_tamper_anomaly",
                    "_consumption_delta_dec",
                ]
            ),
            is_cum_energy=is_cum_energy,
        )

    delta_overflow_mask = pl.col("_consumption_delta_dec").is_not_null() & (
        pl.col("_consumption_delta_dec").abs() >= ceiling_lit
    )
    delta_overflow_bad = valid.filter(delta_overflow_mask).with_columns(
        pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value).alias("_err_code"),
        pl.lit("Computed consumption_delta overflows Decimal(18, 6) physical ceiling.").alias(
            "_err_detail"
        ),
    )
    quarantine.collect(delta_overflow_bad, "_err_code", "_err_detail")
    valid = valid.filter(~delta_overflow_mask)

    rollover_adjusted_count = (
        int(valid.get_column("_rolled_over").sum()) if not valid.is_empty() else 0
    )
    valid = valid.with_columns(
        pl.when(pl.col("_rolled_over"))
        .then(pl.lit(QualityFlag.REGISTER_ROLLOVER_ADJUSTED.value))
        .otherwise(pl.col("_quality_flag"))
        .alias("_quality_flag")
    ).drop(["_prev_raw_dial", "_dial_modulus", "_rolled_over", "_tamper_anomaly"])
    return valid, rollover_adjusted_count


def project_silver_frame(
    valid: pl.DataFrame,
    *,
    hes_vendor_str: str,
    batch_id: str,
    original_batch_id: str | None,
) -> pl.DataFrame:
    """Stage 7: Project validated rows into the exact 30-column SILVER_READINGS_SCHEMA."""
    valid = valid.sort("row_index")
    orig_batch_expr = (
        pl.col("_row_original_batch_id").fill_null(original_batch_id)
        if "_row_original_batch_id" in valid.columns
        else pl.lit(original_batch_id, dtype=pl.String)
    )
    return valid.select(
        pl.col("_serial_clean").cast(pl.String).alias("meter_serial"),
        pl.coalesce([pl.col("_asset_sp_code"), pl.col("service_point_code")])
        .cast(pl.String)
        .alias("service_point_code"),
        pl.col("_asset_premise_code").cast(pl.String).alias("premise_code"),
        pl.col("_asset_feeder_id").cast(pl.String).alias("feeder_id"),
        pl.col("_asset_transformer_id").cast(pl.String).alias("transformer_id"),
        pl.col("profile_type").cast(pl.String),
        pl.col("_obis_canonical").cast(pl.String).alias("obis_code"),
        pl.col("_reading_kind").cast(pl.String).alias("reading_kind"),
        pl.col("_tariff_tier").cast(pl.Int32).alias("tariff_tier"),
        pl.col("_cap_utc").alias("captured_at_utc"),
        pl.col("_meas_utc").alias("measured_at_utc"),
        pl.when(pl.col("interval_minutes").is_not_null() & (pl.col("interval_minutes") > 0))
        .then(pl.col("_meas_utc") - pl.duration(minutes=pl.col("interval_minutes")))
        .otherwise(None)
        .alias("interval_start_utc"),
        pl.col("_meas_local_iso").cast(pl.String).alias("local_timestamp"),
        pl.col("_meas_is_dst").cast(pl.Boolean).alias("is_dst_transition"),
        pl.col("_scaled_dec").round(6).cast(pl.Decimal(18, 6)).alias("value"),
        pl.col("_unit_norm_dec").round(6).cast(pl.Decimal(18, 6)).alias("raw_value"),
        pl.col("_consumption_delta_dec")
        .round(6)
        .cast(pl.Decimal(18, 6))
        .alias("consumption_delta"),
        pl.col("_multiplier").cast(pl.Decimal(18, 6)).alias("multiplier"),
        pl.col("_target_unit").cast(pl.String).alias("unit"),
        pl.col("revision").cast(pl.Int32),
        pl.col("status_word").cast(pl.Int64),
        pl.col("reading_reason").cast(pl.Int32),
        pl.col("data_source").cast(pl.Int32),
        pl.col("voltage_v").cast(pl.Float64),
        pl.col("_quality_flag").cast(pl.String).alias("quality_flag"),
        pl.lit(hes_vendor_str, dtype=pl.String).alias("source_hes"),
        pl.lit(batch_id, dtype=pl.String).alias("source_batch_id"),
        orig_batch_expr.cast(pl.String).alias("original_batch_id"),
        pl.col("raw_byte_offset").cast(pl.Int64),
        pl.col("raw_byte_length").cast(pl.Int32),
    )
