"""Surgical Quarantine Reprocess coordinator with Dry-Run Diff Preview & manifest audit."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime

import polars as pl
import pyarrow as pa
import structlog

from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    EnergyIdPrefix,
)
from energy.domain.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.domain.vee.engine_rules.policy import PreVeeResult
from energy.domain.vee.pipeline._pipeline_manifest import (
    claim_batch_manifest,
    commit_quarantine_then_silver,
    fail_manifest_best_effort,
)
from energy.domain.vee.pipeline._pipeline_shared import (
    default_utc_clock,
    resolve_assets_table,
)
from energy.domain.vee.pipeline._reprocess_models import (
    ReprocessDryRunDiff,
    ReprocessMode,
    ReprocessQuarantineCommand,
    ReprocessQuarantineResult,
    build_reprocess_diff,
)
from energy.domain.vee.pipeline._reprocess_scope import (
    build_reprocess_replay_result,
    count_reasons_vectorized,
    load_and_scope_quarantine,
    project_scoped_quarantine_to_raw,
)
from energy.domain.vee.ports.sinks import SilverReadingsSinkPort
from energy.domain.vee.ports.storage import BatchIngestContext
from energy.domain.vee.schemas.arrow_schemas import MAX_UNCOMPRESSED_TABLE_BYTES
from seedwork import (
    ConflictError,
    DomainError,
    InternalError,
    Result,
    ValidationError,
    generate_id,
    normalize_optional_utc,
)
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


class ReprocessQuarantineCoordinator:
    """Re-evaluates quarantined rows after asset/OBIS fixes with surgical scope & manifest audit."""

    def __init__(
        self,
        *,
        storage: ObjectStoragePort,
        pre_vee_engine: PolarsPreVeeEngine,
        silver_sink: SilverReadingsSinkPort,
        manifest_repo: BatchManifestRepositoryPort | None = None,
        max_decoded_table_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
        clock: Callable[[], datetime] = default_utc_clock,
    ) -> None:
        if max_decoded_table_bytes <= 0:
            raise ValueError("max_decoded_table_bytes must be positive")
        self._storage = storage
        self._pre_vee_engine = pre_vee_engine
        self._silver_sink = silver_sink
        self._manifest_repo = manifest_repo
        self._max_decoded_table_bytes = max_decoded_table_bytes
        self._clock = clock

    async def preview(
        self,
        command: ReprocessQuarantineCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        """Run a read-only dry-run preview without mutating Silver, Quarantine, or BatchManifest."""
        return await self.execute(replace(command, mode=ReprocessMode.DRY_RUN), now_utc=now_utc)

    async def commit(
        self,
        command: ReprocessQuarantineCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        """Promote fixed quarantined rows to Silver with full lineage and manifest audit trail."""
        return await self.execute(replace(command, mode=ReprocessMode.COMMIT), now_utc=now_utc)

    async def _commit_promoted_rows(
        self,
        *,
        command: ReprocessQuarantineCommand,
        reprocess_ctx: BatchIngestContext,
        reprocess_batch_id: str,
        reprocess_fingerprint: str,
        quarantine_bytes_len: int,
        existing_manifest: BatchManifest | None,
        diff: ReprocessDryRunDiff,
        pre_vee: PreVeeResult,
        ts_now: datetime,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        active_manifest: BatchManifest | None = None
        if self._manifest_repo is not None:
            claim_res = await claim_batch_manifest(
                self._manifest_repo,
                existing=existing_manifest,
                batch_id=reprocess_batch_id,
                hes_vendor=reprocess_ctx.hes_vendor,
                hes_endpoint_key=reprocess_ctx.hes_endpoint_key,
                bronze_uri=command.quarantine_uri,
                bronze_sha256=reprocess_fingerprint,
                bronze_bytes=quarantine_bytes_len,
                raw_row_count=pre_vee.counts.raw_row_count,
                received_at_utc=ts_now,
                correlation_id=reprocess_ctx.correlation_id,
                conflict_code="REPROCESS_ALREADY_IN_PROGRESS",
                conflict_message=(
                    f"Quarantine snapshot '{command.quarantine_uri}' is already being reprocessed."
                ),
                conflict_hint="Wait for the active reprocess workflow to complete.",
            )
            if claim_res.is_err:
                return Result.fail(claim_res.unwrap_err())
            active_manifest, _ = claim_res.unwrap()

        finalized = False
        try:
            commit_res = await commit_quarantine_then_silver(
                self._silver_sink,
                pre_vee=pre_vee,
                ctx=reprocess_ctx,
                manifest_repo=self._manifest_repo,
                active_manifest=active_manifest,
                normalized_at_utc=ts_now,
            )
            if commit_res.is_err:
                return Result.fail(commit_res.unwrap_err())
            remaining_q_uri, silver_receipt, final_manifest = commit_res.unwrap()
            finalized = True
            logger.info(
                "quarantine_reprocess_committed",
                reprocess_batch_id=reprocess_batch_id,
                quarantine_uri=command.quarantine_uri,
                promoted_rows=diff.would_promote_to_silver,
                remaining_quarantined_rows=diff.would_remain_quarantined,
                remaining_quarantine_uri=remaining_q_uri,
            )
            return Result.ok(
                ReprocessQuarantineResult(
                    reprocess_batch_id=reprocess_batch_id,
                    mode=ReprocessMode.COMMIT,
                    diff=diff,
                    pre_vee=pre_vee,
                    silver_receipt=silver_receipt,
                    remaining_quarantine_uri=remaining_q_uri,
                    manifest=final_manifest,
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
                "quarantine_reprocess_unexpected_error",
                reprocess_batch_id=reprocess_batch_id,
                quarantine_uri=command.quarantine_uri,
            )
            return Result.fail(
                InternalError(
                    code="QUARANTINE_REPROCESS_FAILED",
                    message=f"Quarantine reprocess failed for '{command.quarantine_uri}': {exc}",
                    remediation_hint="Inspect Quarantine object and Silver sink logs, then retry.",
                )
            )
        finally:
            if not finalized and active_manifest is not None and self._manifest_repo is not None:
                await fail_manifest_best_effort(
                    self._manifest_repo,
                    active_manifest,
                    log_event="reprocess_manifest_mark_failed_save_error",
                )

    async def execute(
        self,
        command: ReprocessQuarantineCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        """Preview or promote fixed quarantined rows with vectorized Arrow Compute & manifest audit."""
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc", default_now=self._clock())
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts_now = ts_res.unwrap()

        loaded_res = await load_and_scope_quarantine(
            self._storage,
            command,
            max_decoded_table_bytes=self._max_decoded_table_bytes,
        )
        if loaded_res.is_err:
            return Result.fail(loaded_res.unwrap_err())
        quarantine_bytes, reprocess_fingerprint, scoped_table, before_reasons = loaded_res.unwrap()

        existing_manifest: BatchManifest | None = None
        if self._manifest_repo is not None:
            existing_manifest = await self._manifest_repo.get_by_bronze_sha256(
                reprocess_fingerprint
            )
            if existing_manifest is not None and existing_manifest.status in (
                BatchStatus.NORMALIZED,
                BatchStatus.DELIVERED,
            ):
                return Result.ok(
                    build_reprocess_replay_result(
                        existing_manifest, mode=command.mode, before_reasons=before_reasons
                    )
                )
        if existing_manifest is not None and existing_manifest.status is BatchStatus.PROCESSING:
            return Result.fail(
                ConflictError(
                    code="REPROCESS_ALREADY_IN_PROGRESS",
                    message=f"Quarantine snapshot '{command.quarantine_uri}' is already being reprocessed.",
                    remediation_hint="Wait for the active reprocess workflow to complete.",
                )
            )

        proj_res = await project_scoped_quarantine_to_raw(
            scoped_table,
            quarantine_uri=command.quarantine_uri,
            schema_error_policy=command.schema_error_policy,
        )
        if proj_res.is_err:
            return Result.fail(proj_res.unwrap_err())
        raw_table, row_bronze_uris, row_orig_ids, target_serials = proj_res.unwrap()

        assets_res = await resolve_assets_table(command.meter_assets, meter_serials=target_serials)
        if assets_res.is_err:
            return Result.fail(assets_res.unwrap_err())

        reprocess_batch_id = (
            existing_manifest.id
            if existing_manifest is not None
            else (command.reprocess_batch_id or generate_id(EnergyIdPrefix.BATCH_MANIFEST))
        )
        reprocess_ctx = replace(
            command.context,
            batch_id=reprocess_batch_id,
            partition_date_utc=command.context.partition_date_utc or ts_now,
            original_batch_id=command.context.original_batch_id or command.context.batch_id,
        )
        try:
            vee_res = await asyncio.to_thread(
                self._pre_vee_engine.evaluate,
                raw_table,
                context=reprocess_ctx,
                bronze_uri=command.quarantine_uri,
                meter_assets=assets_res.unwrap(),
                vee_policy=command.vee_policy,
                outage_clustering_policy=command.outage_clustering_policy,
                now_utc=ts_now,
                row_bronze_uris=row_bronze_uris,
                row_original_batch_ids=row_orig_ids,
            )
        except (pa.ArrowException, pl.exceptions.PolarsError, ValueError, TypeError) as exc:
            logger.exception(
                "quarantine_reprocess_pre_vee_failed", quarantine_uri=command.quarantine_uri
            )
            return Result.fail(
                ValidationError(
                    code="QUARANTINE_PRE_VEE_FAILED",
                    message=f"Pre-VEE evaluation failed on Quarantine snapshot: {exc}",
                    remediation_hint="Inspect Quarantine snapshot schema and Pre-VEE policy.",
                )
            )
        if vee_res.is_err:
            return Result.fail(vee_res.unwrap_err())
        pre_vee = vee_res.unwrap()

        after_reasons = await asyncio.to_thread(count_reasons_vectorized, pre_vee.quarantine_table)
        diff = build_reprocess_diff(
            pre_vee, before_reasons=before_reasons, after_reasons=after_reasons
        )

        if command.mode is ReprocessMode.DRY_RUN:
            logger.info(
                "quarantine_reprocess_dry_run",
                quarantine_uri=command.quarantine_uri,
                evaluated=diff.total_quarantined_evaluated,
                would_promote=diff.would_promote_to_silver,
                would_remain=diff.would_remain_quarantined,
            )
            return Result.ok(
                ReprocessQuarantineResult(
                    reprocess_batch_id=reprocess_batch_id,
                    mode=ReprocessMode.DRY_RUN,
                    diff=diff,
                    pre_vee=pre_vee,
                )
            )
        if pre_vee.silver_table.num_rows == 0:
            remaining_uri = (
                command.quarantine_uri if pre_vee.quarantine_table.num_rows > 0 else None
            )
            logger.info(
                "quarantine_reprocess_zero_promoted_noop",
                reprocess_batch_id=reprocess_batch_id,
                quarantine_uri=command.quarantine_uri,
                remaining_quarantined_rows=diff.would_remain_quarantined,
            )
            return Result.ok(
                ReprocessQuarantineResult(
                    reprocess_batch_id=reprocess_batch_id,
                    mode=ReprocessMode.COMMIT,
                    diff=diff,
                    pre_vee=pre_vee,
                    remaining_quarantine_uri=remaining_uri,
                )
            )

        return await self._commit_promoted_rows(
            command=command,
            reprocess_ctx=reprocess_ctx,
            reprocess_batch_id=reprocess_batch_id,
            reprocess_fingerprint=reprocess_fingerprint,
            quarantine_bytes_len=len(quarantine_bytes),
            existing_manifest=existing_manifest,
            diff=diff,
            pre_vee=pre_vee,
            ts_now=ts_now,
        )
