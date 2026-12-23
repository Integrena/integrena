"""Shared BatchManifest lifecycle claiming and Quarantine-first Silver commit helpers."""

from __future__ import annotations

from datetime import datetime

import structlog

from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    HesVendor,
)
from energy.domain.vee.engine_rules.policy import PreVeeResult
from energy.domain.vee.ports.sinks import SilverReadingsSinkPort
from energy.domain.vee.ports.storage import BatchIngestContext, SilverCommitReceipt
from seedwork import ConflictError, DomainError, Result

logger = structlog.get_logger(__name__)


async def fail_manifest_best_effort(
    manifest_repo: BatchManifestRepositoryPort,
    manifest: BatchManifest,
    *,
    log_event: str,
) -> None:
    """Transition an active manifest to FAILED and persist it without raising."""
    failed_res = manifest.mark_failed()
    if failed_res.is_ok:
        save_res = await manifest_repo.save(failed_res.unwrap())
        if save_res.is_err:
            logger.error(
                log_event,
                batch_id=manifest.id,
                error=save_res.unwrap_err().message,
            )


async def claim_batch_manifest(
    manifest_repo: BatchManifestRepositoryPort,
    *,
    existing: BatchManifest | None,
    batch_id: str,
    hes_vendor: HesVendor | str,
    hes_endpoint_key: str,
    bronze_uri: str,
    bronze_sha256: str,
    bronze_bytes: int,
    raw_row_count: int,
    received_at_utc: datetime,
    correlation_id: str | None,
    conflict_code: str,
    conflict_message: str,
    conflict_hint: str,
) -> Result[tuple[BatchManifest, bool], DomainError]:
    """Claim an active PROCESSING manifest or report an idempotent NORMALIZED/DELIVERED hit."""
    if existing is not None:
        if existing.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED):
            return Result.ok((existing, True))
        if existing.status is BatchStatus.PROCESSING:
            return Result.fail(
                ConflictError(
                    code=conflict_code,
                    message=conflict_message,
                    remediation_hint=conflict_hint,
                )
            )
        claim_res = existing.mark_processing()
    else:
        vendor_str = hes_vendor.value if isinstance(hes_vendor, HesVendor) else str(hes_vendor)
        init_res = BatchManifest.received(
            batch_id=batch_id,
            hes_vendor=vendor_str,
            hes_endpoint_key=hes_endpoint_key,
            bronze_uri=bronze_uri,
            bronze_sha256=bronze_sha256,
            bronze_bytes=bronze_bytes,
            raw_row_count=raw_row_count,
            received_at_utc=received_at_utc,
            correlation_id=correlation_id,
        )
        if init_res.is_err:
            return Result.fail(init_res.unwrap_err())
        claim_res = init_res.unwrap().mark_processing()

    if claim_res.is_err:
        return Result.fail(claim_res.unwrap_err())
    saved_claim = await manifest_repo.save(claim_res.unwrap())
    if saved_claim.is_err:
        return Result.fail(saved_claim.unwrap_err())
    return Result.ok((saved_claim.unwrap(), False))


async def commit_quarantine_then_silver(
    silver_sink: SilverReadingsSinkPort,
    *,
    pre_vee: PreVeeResult,
    ctx: BatchIngestContext,
    manifest_repo: BatchManifestRepositoryPort | None,
    active_manifest: BatchManifest | None,
    normalized_at_utc: datetime,
) -> Result[tuple[str | None, SilverCommitReceipt, BatchManifest | None], DomainError]:
    """Write Quarantine first (deterministic overwrite), then Silver, then mark manifest normalized."""
    quarantine_res = await silver_sink.write_quarantine(pre_vee.quarantine_table, ctx)
    if quarantine_res.is_err:
        return Result.fail(quarantine_res.unwrap_err())
    quarantine_uri = quarantine_res.unwrap()

    silver_res = await silver_sink.write_silver(pre_vee.silver_table, ctx)
    if silver_res.is_err:
        return Result.fail(silver_res.unwrap_err())
    receipt = silver_res.unwrap()

    final_manifest: BatchManifest | None = None
    if active_manifest is not None and manifest_repo is not None:
        normalized_res = active_manifest.mark_normalized(
            silver_uri=receipt.silver_uri,
            quarantine_uri=quarantine_uri,
            valid_row_count=pre_vee.counts.valid_row_count,
            quarantined_row_count=pre_vee.counts.quarantined_row_count,
            duplicate_row_count=pre_vee.counts.duplicate_row_count,
            normalized_at_utc=normalized_at_utc,
        )
        if normalized_res.is_err:
            return Result.fail(normalized_res.unwrap_err())
        saved_final = await manifest_repo.save(normalized_res.unwrap())
        if saved_final.is_err:
            return Result.fail(saved_final.unwrap_err())
        final_manifest = saved_final.unwrap()

    return Result.ok((quarantine_uri, receipt, final_manifest))
