"""Cross-timezone SCD-2 probe error recovery for meters relocated between DST/non-DST zones."""

from __future__ import annotations

import polars as pl

from energy.domain.vee.engine_rules._timezone_dst_polars import resolve_timestamps_polars
from energy.domain.vee.engine_rules.policy import VeePolicy


def recover_cross_tz_probe_errors(
    probe_errors: pl.DataFrame,
    *,
    assets_df: pl.DataFrame,
    vee_policy: VeePolicy,
    fold_keys: tuple[str, ...],
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Recover readings that failed under latest probe_tz because an older SCD-2 version used a different TZ."""
    multi_tz = probe_errors.filter(pl.col("_tz_count").fill_null(0) > 1)
    if multi_tz.is_empty() or assets_df.is_empty():
        return probe_errors.head(0).drop(["_meas_err_code", "_meas_err_detail"]), probe_errors

    single_tz_bad = probe_errors.filter(pl.col("_tz_count").fill_null(0) <= 1)
    right = assets_df.select(
        pl.col("meter_serial").alias("_asset_serial"),
        pl.col("iana_timezone").alias("_hist_tz"),
        pl.col("effective_from_utc").alias("_eff_from"),
        pl.col("effective_to_utc").alias("_eff_to"),
    ).sort(["_asset_serial", "_eff_from"])

    candidate_tzs: list[str] = [
        str(v)
        for v in assets_df.filter(
            pl.col("meter_serial").is_in(multi_tz.get_column("_serial_clean").unique().to_list())
        )
        .get_column("iana_timezone")
        .unique()
        .to_list()
    ]

    remaining = multi_tz
    recovered_parts: list[pl.DataFrame] = []
    base_cols = [c for c in probe_errors.columns if c not in ("_meas_err_code", "_meas_err_detail")]

    for cand_tz in candidate_tzs:
        if remaining.is_empty():
            break
        to_try = remaining.filter(pl.col("_active_tz") != cand_tz)
        if to_try.is_empty():
            continue
        re_in = (
            to_try.drop(
                [
                    "_meas_utc",
                    "_meas_local_iso",
                    "_meas_is_dst",
                    "_meas_ambig_resolved",
                    "_meas_err_code",
                    "_meas_err_detail",
                ]
            )
            .sort("row_index")
            .with_columns(pl.lit(cand_tz, dtype=pl.String).alias("_active_tz"))
        )
        resolved = resolve_timestamps_polars(
            re_in,
            ts_col="raw_measured_at",
            tz_col="_active_tz",
            out_prefix="_meas",
            ambiguous_policy=vee_policy.dst_ambiguous_policy,
            fold_group_cols=fold_keys,
        )
        resolved_ok = resolved.filter(pl.col("_meas_err_code").is_null()).drop(
            ["_meas_err_code", "_meas_err_detail"]
        )
        if resolved_ok.is_empty():
            continue
        matched = (
            resolved_ok.sort(["_serial_clean", "_meas_utc"])
            .join_asof(
                right,
                left_on="_meas_utc",
                right_on="_eff_from",
                by_left="_serial_clean",
                by_right="_asset_serial",
                strategy="backward",
                check_sortedness=False,
            )
            .filter(
                pl.col("_eff_from").is_not_null()
                & (pl.col("_eff_to").is_null() | (pl.col("_meas_utc") < pl.col("_eff_to")))
                & (pl.col("_hist_tz") == cand_tz)
            )
            .select(base_cols)
        )
        if not matched.is_empty():
            recovered_parts.append(matched)
            matched_ids = matched.get_column("row_index").to_list()
            remaining = remaining.filter(~pl.col("row_index").is_in(matched_ids))

    recovered_df = (
        pl.concat(recovered_parts, how="vertical")
        if recovered_parts
        else probe_errors.head(0).select(base_cols)
    )
    still_bad = pl.concat([single_tz_bad, remaining], how="vertical")
    return recovered_df, still_bad
