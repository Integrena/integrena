"""Stage 2: Vectorized asset existence probe, cross-TZ recovery, SCD-2 join_asof & DST resolution."""

from __future__ import annotations

import polars as pl

from energy.domain.models import QuarantineReasonCode
from energy.domain.vee.engine_rules._cross_tz_recovery import recover_cross_tz_probe_errors
from energy.domain.vee.engine_rules._lookups import QuarantineCollector
from energy.domain.vee.engine_rules._timezone_dst_polars import resolve_timestamps_polars
from energy.domain.vee.engine_rules.policy import VeePolicy

_FOLD_KEYS: tuple[str, ...] = ("_serial_clean", "profile_type", "_obis_canonical", "revision")


def join_scd2_assets(
    valid: pl.DataFrame,
    *,
    assets_df: pl.DataFrame,
    vee_policy: VeePolicy,
    fold_keys: tuple[str, ...],
) -> pl.DataFrame:
    """Vectorized SCD Type-2 join_asof with clean single-pass re-resolution for cross-TZ swaps."""
    if assets_df.is_empty():
        return valid.with_columns(
            pl.lit(None, dtype=pl.Boolean).alias("_scd2_matched"),
            pl.lit(None, dtype=pl.String).alias("_asset_sp_code"),
            pl.lit(None, dtype=pl.String).alias("_asset_premise_code"),
            pl.lit(None, dtype=pl.String).alias("_asset_feeder_id"),
            pl.lit(None, dtype=pl.String).alias("_asset_transformer_id"),
            pl.lit(None, dtype=pl.Decimal(18, 6)).alias("_asset_multiplier"),
            pl.lit(None, dtype=pl.Int32).alias("_asset_register_digits"),
            pl.lit(None, dtype=pl.Boolean).alias("_asset_solar"),
            pl.col("_active_tz").alias("_effective_tz"),
        )

    right = assets_df.rename(
        {
            "meter_serial": "_asset_serial",
            "service_point_code": "_asset_sp_code",
            "premise_code": "_asset_premise_code",
            "feeder_id": "_asset_feeder_id",
            "transformer_id": "_asset_transformer_id",
            "iana_timezone": "_asset_tz",
            "multiplier": "_asset_multiplier",
            "register_digits": "_asset_register_digits",
            "is_solar_bidirectional": "_asset_solar",
            "effective_from_utc": "_eff_from",
            "effective_to_utc": "_eff_to",
        }
    ).sort(["_asset_serial", "_eff_from"])

    def _asof_join(frame: pl.DataFrame) -> pl.DataFrame:
        joined = (
            frame.sort(["_serial_clean", "_meas_utc"])
            .join_asof(
                right,
                left_on="_meas_utc",
                right_on="_eff_from",
                by_left="_serial_clean",
                by_right="_asset_serial",
                strategy="backward",
                check_sortedness=False,
            )
            .with_columns(
                (
                    pl.col("_eff_from").is_not_null()
                    & (pl.col("_eff_to").is_null() | (pl.col("_meas_utc") < pl.col("_eff_to")))
                ).alias("_in_window")
            )
        )
        return joined.with_columns(
            pl.when(pl.col("_in_window")).then(pl.lit(True)).otherwise(None).alias("_scd2_matched"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_sp_code"))
            .otherwise(None)
            .alias("_asset_sp_code"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_premise_code"))
            .otherwise(None)
            .alias("_asset_premise_code"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_feeder_id"))
            .otherwise(None)
            .alias("_asset_feeder_id"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_transformer_id"))
            .otherwise(None)
            .alias("_asset_transformer_id"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_multiplier"))
            .otherwise(None)
            .alias("_asset_multiplier"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_register_digits"))
            .otherwise(None)
            .alias("_asset_register_digits"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_solar"))
            .otherwise(None)
            .alias("_asset_solar"),
            pl.when(pl.col("_in_window"))
            .then(pl.col("_asset_tz"))
            .otherwise(pl.col("_active_tz"))
            .alias("_effective_tz"),
        ).drop(["_eff_from", "_eff_to", "_in_window", "_asset_tz"])

    joined = _asof_join(valid)
    tz_changed_mask = pl.col("_scd2_matched").is_not_null() & (
        pl.col("_effective_tz") != pl.col("_active_tz")
    )
    changed = joined.filter(tz_changed_mask)
    if changed.is_empty():
        return joined

    unchanged = joined.filter(~tz_changed_mask).with_columns(
        pl.lit(None, dtype=pl.String).alias("_reswap_err_code"),
        pl.lit(None, dtype=pl.String).alias("_reswap_err_detail"),
    )
    re_input = (
        changed.sort("row_index")
        .drop(
            [
                "_meas_utc",
                "_meas_local_iso",
                "_meas_is_dst",
                "_meas_ambig_resolved",
                "_scd2_matched",
                "_asset_sp_code",
                "_asset_premise_code",
                "_asset_feeder_id",
                "_asset_transformer_id",
                "_asset_multiplier",
                "_asset_register_digits",
                "_asset_solar",
            ]
        )
        .with_columns(pl.col("_effective_tz").alias("_active_tz"))
    )
    re_resolved = resolve_timestamps_polars(
        re_input,
        ts_col="raw_measured_at",
        tz_col="_active_tz",
        out_prefix="_meas",
        ambiguous_policy=vee_policy.dst_ambiguous_policy,
        fold_group_cols=fold_keys,
    )
    re_err = (
        re_resolved.filter(pl.col("_meas_err_code").is_not_null())
        .with_columns(
            pl.col("_meas_err_code").alias("_reswap_err_code"),
            pl.col("_meas_err_detail").alias("_reswap_err_detail"),
            pl.lit(None, dtype=pl.Boolean).alias("_scd2_matched"),
            pl.lit(None, dtype=pl.String).alias("_asset_sp_code"),
            pl.lit(None, dtype=pl.String).alias("_asset_premise_code"),
            pl.lit(None, dtype=pl.String).alias("_asset_feeder_id"),
            pl.lit(None, dtype=pl.String).alias("_asset_transformer_id"),
            pl.lit(None, dtype=pl.Decimal(18, 6)).alias("_asset_multiplier"),
            pl.lit(None, dtype=pl.Int32).alias("_asset_register_digits"),
            pl.lit(None, dtype=pl.Boolean).alias("_asset_solar"),
        )
        .drop(["_meas_err_code", "_meas_err_detail"])
    )
    re_ok = re_resolved.filter(pl.col("_meas_err_code").is_null()).drop(
        ["_meas_err_code", "_meas_err_detail", "_effective_tz"]
    )
    re_joined = _asof_join(re_ok).with_columns(
        pl.lit(None, dtype=pl.String).alias("_reswap_err_code"),
        pl.lit(None, dtype=pl.String).alias("_reswap_err_detail"),
    )
    return pl.concat(
        [unchanged, re_joined.select(unchanged.columns), re_err.select(unchanged.columns)],
        how="vertical",
    )


def apply_stage2_asset_and_dst(
    valid: pl.DataFrame,
    *,
    assets_df: pl.DataFrame,
    default_iana_timezone: str,
    vee_policy: VeePolicy,
    quarantine: QuarantineCollector,
) -> pl.DataFrame:
    """Run Stage 2: asset existence check, measured_at DST, SCD-2 join_asof, and captured_at DST."""
    latest_tz_df = (
        assets_df.group_by("meter_serial")
        .agg(
            pl.col("iana_timezone").last().alias("_probe_tz"),
            pl.col("iana_timezone").n_unique().alias("_tz_count"),
        )
        .with_columns(pl.lit(True).alias("_asset_known"))
    )
    valid = valid.join(latest_tz_df, left_on="_serial_clean", right_on="meter_serial", how="left")

    if vee_policy.require_known_meter_asset:
        unknown_asset_df = valid.filter(pl.col("_asset_known").is_null()).with_columns(
            pl.lit(QuarantineReasonCode.UNKNOWN_METER_ASSET.value).alias("_err_code"),
            pl.lit("Meter serial not found in Meter Asset Directory.").alias("_err_detail"),
        )
        quarantine.collect(unknown_asset_df, "_err_code", "_err_detail")
        valid = valid.filter(pl.col("_asset_known").is_not_null())
    if valid.is_empty():
        return valid

    valid = valid.with_columns(
        pl.col("_probe_tz").fill_null(default_iana_timezone).alias("_active_tz"),
        pl.coalesce(
            [
                pl.when(pl.col("raw_captured_at").str.strip_chars() != "")
                .then(pl.col("raw_captured_at"))
                .otherwise(None),
                pl.col("raw_measured_at"),
            ]
        ).alias("_cap_src"),
    )
    valid = resolve_timestamps_polars(
        valid,
        ts_col="raw_measured_at",
        tz_col="_active_tz",
        out_prefix="_meas",
        ambiguous_policy=vee_policy.dst_ambiguous_policy,
        fold_group_cols=_FOLD_KEYS,
    )

    probe_errors = valid.filter(pl.col("_meas_err_code").is_not_null())
    probe_ok = valid.filter(pl.col("_meas_err_code").is_null()).drop(
        ["_meas_err_code", "_meas_err_detail"]
    )
    if not probe_errors.is_empty():
        recovered, still_bad = recover_cross_tz_probe_errors(
            probe_errors,
            assets_df=assets_df,
            vee_policy=vee_policy,
            fold_keys=_FOLD_KEYS,
        )
        quarantine.collect(still_bad, "_meas_err_code", "_meas_err_detail")
        valid = (
            pl.concat([probe_ok, recovered.select(probe_ok.columns)], how="vertical").sort(
                "row_index"
            )
            if not recovered.is_empty()
            else probe_ok
        )
    else:
        valid = probe_ok
    if valid.is_empty():
        return valid

    valid = join_scd2_assets(
        valid, assets_df=assets_df, vee_policy=vee_policy, fold_keys=_FOLD_KEYS
    )
    if vee_policy.require_known_meter_asset:
        no_window_df = valid.filter(pl.col("_scd2_matched").is_null()).with_columns(
            pl.lit(QuarantineReasonCode.UNKNOWN_METER_ASSET.value).alias("_err_code"),
            pl.lit("No active MeterAsset SCD-2 version effective at reading timestamp.").alias(
                "_err_detail"
            ),
        )
        quarantine.collect(no_window_df, "_err_code", "_err_detail")
        valid = valid.filter(pl.col("_scd2_matched").is_not_null())

    if "_reswap_err_code" in valid.columns:
        quarantine.collect(
            valid.filter(pl.col("_reswap_err_code").is_not_null()),
            "_reswap_err_code",
            "_reswap_err_detail",
        )
        valid = valid.filter(pl.col("_reswap_err_code").is_null()).drop(
            ["_reswap_err_code", "_reswap_err_detail"]
        )
    if valid.is_empty():
        return valid

    valid = resolve_timestamps_polars(
        valid.sort("row_index"),
        ts_col="_cap_src",
        tz_col="_effective_tz",
        out_prefix="_cap",
        ambiguous_policy=vee_policy.dst_ambiguous_policy,
        fold_group_cols=(*_FOLD_KEYS, "_meas_utc"),
    )
    quarantine.collect(
        valid.filter(pl.col("_cap_err_code").is_not_null()), "_cap_err_code", "_cap_err_detail"
    )
    return valid.filter(pl.col("_cap_err_code").is_null()).drop(
        ["_cap_err_code", "_cap_err_detail"]
    )
