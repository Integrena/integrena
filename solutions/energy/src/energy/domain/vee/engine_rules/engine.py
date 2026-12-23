"""Pure vectorized Polars/PyArrow Pre-VEE engine (zero Python row loops, Zero-Loss Proof)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

import polars as pl
import pyarrow as pa
import structlog

from energy.domain.models import (
    HesVendor,
    MeterAssetVeeSnapshot,
    ObisMappingRegistry,
)
from energy.domain.vee.engine_rules._lookups import QuarantineCollector
from energy.domain.vee.engine_rules._post_dedup_stages import (
    apply_stage5_spike_guard,
    apply_stage6_rollover,
    project_silver_frame,
)
from energy.domain.vee.engine_rules._scd2_join import apply_stage2_asset_and_dst
from energy.domain.vee.engine_rules._validation_stages import (
    apply_stage1_structural_and_obis,
    apply_stage3_scaling_and_quality,
    apply_stage4_deduplicate,
)
from energy.domain.vee.engine_rules.outage_cluster import FeederOutageClusterer
from energy.domain.vee.engine_rules.policy import (
    BatchAccountingCounts,
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.domain.vee.ports.storage import BatchIngestContext
from energy.domain.vee.schemas.arrow_schemas import (
    METER_ASSET_SNAPSHOT_SCHEMA,
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
    empty_table,
    meter_assets_to_arrow_table,
)
from seedwork import DomainError, InternalError, Result, ValidationError, normalize_optional_utc

logger = structlog.get_logger(__name__)


def _default_utc_now() -> datetime:
    return datetime.now(UTC)


class PolarsPreVeeEngine:
    """Vectorized Polars Pre-VEE engine (zero Python row loops) with Quarantine-and-Continue."""

    def __init__(
        self,
        *,
        obis_registry: ObisMappingRegistry | None = None,
        vee_policy: VeePolicy | None = None,
        outage_clustering_policy: OutageClusteringPolicy | None = None,
        clock: Callable[[], datetime] = _default_utc_now,
    ) -> None:
        self._obis_registry = obis_registry or ObisMappingRegistry.with_defaults()
        self._vee_policy = vee_policy or VeePolicy()
        self._outage_clustering_policy = outage_clustering_policy or OutageClusteringPolicy()
        self._outage_clusterer = FeederOutageClusterer(self._outage_clustering_policy)
        self._clock = clock

    def evaluate(
        self,
        raw_table: pa.Table,
        *,
        context: BatchIngestContext,
        bronze_uri: str,
        meter_assets: Sequence[MeterAssetVeeSnapshot] | pa.Table,
        vee_policy: VeePolicy | None = None,
        outage_clustering_policy: OutageClusteringPolicy | None = None,
        now_utc: datetime | None = None,
        row_bronze_uris: pl.Series | None = None,
        row_original_batch_ids: pl.Series | None = None,
    ) -> Result[PreVeeResult, DomainError]:
        """Vectorized Pre-VEE evaluation accepting either a compact Arrow asset table or Sequence."""
        effective_vee = vee_policy or self._vee_policy
        effective_clustering = outage_clustering_policy or self._outage_clustering_policy
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc", default_now=self._clock())
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        timestamp_now = ts_res.unwrap()
        hes_vendor_str = (
            context.hes_vendor.value
            if isinstance(context.hes_vendor, HesVendor)
            else str(context.hes_vendor)
        )

        raw_row_count = raw_table.num_rows
        if raw_row_count == 0:
            return Result.ok(
                PreVeeResult(
                    silver_table=empty_table(SILVER_READINGS_SCHEMA),
                    quarantine_table=empty_table(QUARANTINE_READINGS_SCHEMA),
                    counts=BatchAccountingCounts(
                        raw_row_count=0,
                        valid_row_count=0,
                        quarantined_row_count=0,
                        duplicate_row_count=0,
                    ),
                    outage_clusters=(),
                    rollover_adjusted_count=0,
                )
            )

        raw_df_obj = pl.from_arrow(raw_table)
        if not isinstance(raw_df_obj, pl.DataFrame):
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_TABLE",
                    message="Expected PyArrow Table convertible to Polars DataFrame.",
                    remediation_hint="Ensure vendor parser emits RAW_PARSED_SCHEMA RecordBatches.",
                )
            )
        raw_df = raw_df_obj
        if row_bronze_uris is not None:
            raw_df = raw_df.with_columns(row_bronze_uris.alias("_row_bronze_uri"))
        if row_original_batch_ids is not None:
            raw_df = raw_df.with_columns(row_original_batch_ids.alias("_row_original_batch_id"))

        assets_arrow = (
            meter_assets
            if isinstance(meter_assets, pa.Table)
            else meter_assets_to_arrow_table(meter_assets)
        )
        assets_df_obj = pl.from_arrow(
            assets_arrow if assets_arrow.num_rows > 0 else empty_table(METER_ASSET_SNAPSHOT_SCHEMA)
        )
        if not isinstance(assets_df_obj, pl.DataFrame):
            return Result.fail(
                ValidationError(
                    code="INVALID_ASSET_SNAPSHOT",
                    message="Expected MeterAsset snapshot convertible to Polars DataFrame.",
                    remediation_hint="Ensure MeterAssetSnapshotPort emits METER_ASSET_SNAPSHOT_SCHEMA.",
                )
            )
        assets_df = assets_df_obj.sort(["meter_serial", "effective_from_utc"])

        quarantine = QuarantineCollector(
            batch_id=context.batch_id,
            original_batch_id=context.original_batch_id,
            hes_vendor=hes_vendor_str,
            hes_endpoint_key=context.hes_endpoint_key,
            default_bronze_uri=bronze_uri,
            now_utc=timestamp_now,
        )

        def _finish(
            silver_df: pl.DataFrame | None,
            *,
            duplicate_row_count: int = 0,
            rollover_adjusted_count: int = 0,
        ) -> Result[PreVeeResult, DomainError]:
            return self._finalize_result(
                silver_df=silver_df,
                quarantine_frames=quarantine.frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=duplicate_row_count,
                rollover_adjusted_count=rollover_adjusted_count,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        valid = apply_stage1_structural_and_obis(
            raw_df,
            obis_registry=self._obis_registry,
            vee_policy=effective_vee,
            quarantine=quarantine,
        )
        if valid.is_empty():
            return _finish(None)

        valid = apply_stage2_asset_and_dst(
            valid,
            assets_df=assets_df,
            default_iana_timezone=context.default_iana_timezone,
            vee_policy=effective_vee,
            quarantine=quarantine,
        )
        if valid.is_empty():
            return _finish(None)

        valid = apply_stage3_scaling_and_quality(
            valid,
            vee_policy=effective_vee,
            quarantine=quarantine,
        )
        if valid.is_empty():
            return _finish(None)

        valid, duplicate_row_count = apply_stage4_deduplicate(valid)

        valid = apply_stage5_spike_guard(
            valid,
            vee_policy=effective_vee,
            quarantine=quarantine,
        )
        if valid.is_empty():
            return _finish(None, duplicate_row_count=duplicate_row_count)

        valid, rollover_adjusted_count = apply_stage6_rollover(
            valid,
            vee_policy=effective_vee,
            quarantine=quarantine,
        )
        if valid.is_empty():
            return _finish(
                None,
                duplicate_row_count=duplicate_row_count,
                rollover_adjusted_count=rollover_adjusted_count,
            )

        silver_df = project_silver_frame(
            valid,
            hes_vendor_str=hes_vendor_str,
            batch_id=context.batch_id,
            original_batch_id=context.original_batch_id,
        )
        return _finish(
            silver_df,
            duplicate_row_count=duplicate_row_count,
            rollover_adjusted_count=rollover_adjusted_count,
        )

    def _finalize_result(
        self,
        *,
        silver_df: pl.DataFrame | None,
        quarantine_frames: list[pl.DataFrame],
        raw_row_count: int,
        duplicate_row_count: int,
        rollover_adjusted_count: int,
        context: BatchIngestContext,
        outage_clustering_policy: OutageClusteringPolicy,
        now_utc: datetime,
    ) -> Result[PreVeeResult, DomainError]:
        silver_table = (
            silver_df.to_arrow().cast(SILVER_READINGS_SCHEMA)
            if silver_df is not None and not silver_df.is_empty()
            else empty_table(SILVER_READINGS_SCHEMA)
        )
        if quarantine_frames:
            q_combined = pl.concat(quarantine_frames, how="vertical").sort("row_index")
            quarantine_table = q_combined.to_arrow().cast(QUARANTINE_READINGS_SCHEMA)
        else:
            quarantine_table = empty_table(QUARANTINE_READINGS_SCHEMA)

        counts = BatchAccountingCounts(
            raw_row_count=raw_row_count,
            valid_row_count=silver_table.num_rows,
            quarantined_row_count=quarantine_table.num_rows,
            duplicate_row_count=duplicate_row_count,
        )
        if not counts.is_zero_loss_balanced:
            logger.error(
                "pre_vee_zero_loss_imbalance",
                batch_id=context.batch_id,
                raw_row_count=counts.raw_row_count,
                valid_row_count=counts.valid_row_count,
                quarantined_row_count=counts.quarantined_row_count,
                duplicate_row_count=counts.duplicate_row_count,
            )
            return Result.fail(
                InternalError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=(
                        f"Batch '{context.batch_id}' failed Zero-Loss accounting: "
                        f"{counts.valid_row_count} + {counts.quarantined_row_count} + "
                        f"{counts.duplicate_row_count} != {counts.raw_row_count}."
                    ),
                    remediation_hint="Inspect Pre-VEE split logic; never commit an unbalanced batch.",
                )
            )

        outage_clusters = self._outage_clusterer.detect_clusters(
            silver_table,
            batch_id=context.batch_id,
            correlation_id=context.correlation_id,
            policy=outage_clustering_policy,
            now_utc=now_utc,
        )

        logger.info(
            "pre_vee_batch_evaluated",
            batch_id=context.batch_id,
            raw_row_count=counts.raw_row_count,
            valid_row_count=counts.valid_row_count,
            quarantined_row_count=counts.quarantined_row_count,
            duplicate_row_count=counts.duplicate_row_count,
            rollover_adjusted_count=rollover_adjusted_count,
            outage_clusters_count=len(outage_clusters),
        )
        return Result.ok(
            PreVeeResult(
                silver_table=silver_table,
                quarantine_table=quarantine_table,
                counts=counts,
                outage_clusters=outage_clusters,
                rollover_adjusted_count=rollover_adjusted_count,
            )
        )
