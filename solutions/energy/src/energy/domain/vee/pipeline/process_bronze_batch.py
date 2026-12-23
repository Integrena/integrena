"""Streaming Bronze -> BinaryIO Parse -> Vectorized Polars Pre-VEE -> Zero-Loss Silver pipeline."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

import polars as pl
import pyarrow as pa
import structlog

from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    HesVendor,
    MeterAssetVeeSnapshot,
)
from energy.domain.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.domain.vee.engine_rules.policy import (
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.domain.vee.pipeline._bronze_spool import (
    parse_spooled_bronze_table,
    spool_and_hash_bronze,
)
from energy.domain.vee.pipeline._pipeline_manifest import (
    claim_batch_manifest,
    commit_quarantine_then_silver,
    fail_manifest_best_effort,
)
from energy.domain.vee.pipeline._pipeline_shared import (
    default_utc_clock,
    extract_unique_meter_serials,
    resolve_assets_table,
)
from energy.domain.vee.ports.parsers import VendorParserRegistryPort
from energy.domain.vee.ports.sinks import (
    MeterAssetSnapshotPort,
    SilverReadingsSinkPort,
)
from energy.domain.vee.ports.storage import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from energy.domain.vee.schemas.arrow_schemas import MAX_UNCOMPRESSED_TABLE_BYTES
from seedwork import DomainError, InternalError, Result, normalize_optional_utc
from storage.ports import DecompressionLimits, ObjectStoragePort

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ProcessBronzeBatchCommand:
    """Co-located CQRS command to process one immutable Bronze AMI payload."""

    bronze_uri: str
    context: BatchIngestContext
    meter_assets: MeterAssetSnapshotPort | Sequence[MeterAssetVeeSnapshot] | pa.Table
    chunk_size: int = 50_000
    vee_policy: VeePolicy | None = None
    outage_clustering_policy: OutageClusteringPolicy | None = None
    decompression_limits: DecompressionLimits = field(default_factory=DecompressionLimits)


@dataclass(frozen=True)
class ProcessBronzeBatchResult:
    """Co-located CQRS outcome carrying the Zero-Loss BatchManifest, receipt, and Pre-VEE metrics."""

    manifest: BatchManifest
    silver_receipt: SilverCommitReceipt | None
    pre_vee: PreVeeResult | None
    was_idempotent_replay: bool = False


class ProcessBronzeBatchCoordinator:
    """Orchestrates streaming Bronze read, atomic manifest claim, Polars Pre-VEE, and Silver commit."""

    def __init__(
        self,
        *,
        storage: ObjectStoragePort,
        parser_registry: VendorParserRegistryPort,
        pre_vee_engine: PolarsPreVeeEngine,
        silver_sink: SilverReadingsSinkPort,
        manifest_repo: BatchManifestRepositoryPort,
        temp_dir: Path | None = None,
        max_decoded_table_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
        clock: Callable[[], datetime] = default_utc_clock,
    ) -> None:
        if max_decoded_table_bytes <= 0:
            raise ValueError("max_decoded_table_bytes must be positive")
        self._storage = storage
        self._parser_registry = parser_registry
        self._pre_vee_engine = pre_vee_engine
        self._silver_sink = silver_sink
        self._manifest_repo = manifest_repo
        self._temp_dir = temp_dir
        self._max_decoded_table_bytes = max_decoded_table_bytes
        self._clock = clock

    async def execute(
        self,
        command: ProcessBronzeBatchCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ProcessBronzeBatchResult, DomainError]:
        """Execute streaming Bronze -> Silver/Quarantine pipeline with crash-safe manifest transitions."""
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc", default_now=self._clock())
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts_now = ts_res.unwrap()

        ctx = (
            command.context
            if command.context.partition_date_utc is not None
            else replace(command.context, partition_date_utc=ts_now)
        )
        vendor_str = (
            ctx.hes_vendor.value if isinstance(ctx.hes_vendor, HesVendor) else str(ctx.hes_vendor)
        )

        spool_res = await spool_and_hash_bronze(
            self._storage,
            bronze_uri=command.bronze_uri,
            batch_id=ctx.batch_id,
            limits=command.decompression_limits,
            temp_dir=self._temp_dir,
        )
        if spool_res.is_err:
            return Result.fail(spool_res.unwrap_err())
        spool = spool_res.unwrap()

        try:
            existing = await self._manifest_repo.get_by_bronze_sha256(spool.bronze_sha256)
            claim_res = await claim_batch_manifest(
                self._manifest_repo,
                existing=existing,
                batch_id=ctx.batch_id,
                hes_vendor=ctx.hes_vendor,
                hes_endpoint_key=ctx.hes_endpoint_key,
                bronze_uri=command.bronze_uri,
                bronze_sha256=spool.bronze_sha256,
                bronze_bytes=spool.bronze_bytes,
                raw_row_count=0,
                received_at_utc=ts_now,
                correlation_id=ctx.correlation_id,
                conflict_code="BATCH_ALREADY_PROCESSING",
                conflict_message=(
                    f"Bronze file '{command.bronze_uri}' (batch '{existing.id if existing else ctx.batch_id}') "
                    "is already actively processing."
                ),
                conflict_hint="Wait for the active worker to complete or fail before retrying.",
            )
            if claim_res.is_err:
                return Result.fail(claim_res.unwrap_err())
            active_manifest, is_replay = claim_res.unwrap()
            if is_replay:
                logger.info(
                    "bronze_batch_idempotent_hit",
                    batch_id=active_manifest.id,
                    bronze_sha256=spool.bronze_sha256,
                )
                return Result.ok(
                    ProcessBronzeBatchResult(
                        manifest=active_manifest,
                        silver_receipt=None,
                        pre_vee=None,
                        was_idempotent_replay=True,
                    )
                )
            ctx = replace(ctx, batch_id=active_manifest.id)

            finalized = False
            try:
                raw_res = await parse_spooled_bronze_table(
                    self._parser_registry,
                    spool.temp_binary,
                    ctx=ctx,
                    bronze_uri=command.bronze_uri,
                    batch_id=active_manifest.id,
                    chunk_size=command.chunk_size,
                    max_decoded_table_bytes=self._max_decoded_table_bytes,
                )
                if raw_res.is_err:
                    return Result.fail(raw_res.unwrap_err())
                raw_table = raw_res.unwrap()

                counted_res = active_manifest.with_raw_row_count(raw_table.num_rows)
                if counted_res.is_err:
                    return Result.fail(counted_res.unwrap_err())
                active_manifest = counted_res.unwrap()

                batch_serials = await asyncio.to_thread(extract_unique_meter_serials, raw_table)
                assets_res = await resolve_assets_table(
                    command.meter_assets, meter_serials=batch_serials
                )
                if assets_res.is_err:
                    return Result.fail(assets_res.unwrap_err())

                vee_res = await asyncio.to_thread(
                    self._pre_vee_engine.evaluate,
                    raw_table,
                    context=ctx,
                    bronze_uri=command.bronze_uri,
                    meter_assets=assets_res.unwrap(),
                    vee_policy=command.vee_policy,
                    outage_clustering_policy=command.outage_clustering_policy,
                    now_utc=ts_now,
                )
                if vee_res.is_err:
                    return Result.fail(vee_res.unwrap_err())
                pre_vee = vee_res.unwrap()

                commit_res = await commit_quarantine_then_silver(
                    self._silver_sink,
                    pre_vee=pre_vee,
                    ctx=ctx,
                    manifest_repo=self._manifest_repo,
                    active_manifest=active_manifest,
                    normalized_at_utc=ts_now,
                )
                if commit_res.is_err:
                    return Result.fail(commit_res.unwrap_err())
                _, receipt, final_manifest = commit_res.unwrap()
                if final_manifest is None:
                    return Result.fail(
                        InternalError(
                            code="BRONZE_MANIFEST_MISSING",
                            message=f"Finalized manifest missing for batch '{active_manifest.id}'.",
                            remediation_hint="Inspect BatchManifest repository save implementation.",
                        )
                    )
                finalized = True

                logger.info(
                    "bronze_batch_pipeline_completed",
                    batch_id=final_manifest.id,
                    hes_vendor=vendor_str,
                    raw_row_count=final_manifest.raw_row_count,
                    valid_row_count=final_manifest.valid_row_count,
                    quarantined_row_count=final_manifest.quarantined_row_count,
                    duplicate_row_count=final_manifest.duplicate_row_count,
                    silver_uri=final_manifest.silver_uri,
                    quarantine_uri=final_manifest.quarantine_uri,
                )
                return Result.ok(
                    ProcessBronzeBatchResult(
                        manifest=final_manifest,
                        silver_receipt=receipt,
                        pre_vee=pre_vee,
                        was_idempotent_replay=False,
                    )
                )
            except (
                pa.ArrowException,
                pl.exceptions.PolarsError,
                OSError,
                ValueError,
                TypeError,
            ) as exc:
                logger.exception(
                    "bronze_batch_pipeline_unexpected_error",
                    batch_id=active_manifest.id,
                    bronze_uri=command.bronze_uri,
                )
                return Result.fail(
                    InternalError(
                        code="BRONZE_PIPELINE_FAILED",
                        message=f"Bronze batch processing failed for '{command.bronze_uri}': {exc}",
                        remediation_hint="Inspect Bronze file integrity and structured worker error logs, then retry.",
                    )
                )
            finally:
                if not finalized:
                    await fail_manifest_best_effort(
                        self._manifest_repo,
                        active_manifest,
                        log_event="batch_manifest_mark_failed_save_error",
                    )
        finally:
            with contextlib.suppress(OSError):
                await asyncio.to_thread(spool.temp_binary.close)
