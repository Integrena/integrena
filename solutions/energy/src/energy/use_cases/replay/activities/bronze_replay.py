"""Stage 1 Bronze re-ingestion replay with Temporal heartbeats and decoded Arrow RAM caps."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import tempfile
from collections.abc import AsyncIterator, Callable
from datetime import datetime
from typing import BinaryIO

import pyarrow as pa
import structlog
from temporalio import activity

from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    EnergyIdPrefix,
    MeterAssetRepositoryPort,
)
from energy.domain.vee.engine_rules import PolarsPreVeeEngine
from energy.domain.vee.ports import (
    BatchIngestContext,
    StreamPayloadLimitExceededError,
    VendorParserRegistryPort,
)
from energy.domain.vee.schemas.arrow_schemas import RAW_PARSED_SCHEMA, empty_table
from energy.domain.vee.sinks import ParquetSilverSink
from energy.use_cases.replay.activities.quarantine_overrides import (
    DEFAULT_REPLAY_HES_VENDOR,
    RepositoryMeterAssetSnapshot,
    extract_unique_serials,
    parse_vendor_slug,
)
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from security import scrub_string_value
from seedwork import PayloadTooLargeError, ReplayKind, generate_id
from storage import DecompressionLimits, ObjectStoragePort
from storage.codecs import StorageCodec
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


async def execute_bronze_replay(
    cmd: ReplayWorkflowInput,
    *,
    object_storage: ObjectStoragePort,
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    meter_asset_repo: MeterAssetRepositoryPort | None,
    parser_registry: VendorParserRegistryPort,
    pre_vee_engine: PolarsPreVeeEngine,
    silver_sink: ParquetSilverSink,
    max_decoded_table_bytes: int,
    clock: Callable[[], datetime],
) -> ReplayWorkflowOutcomeDto:
    """Stream-decompress Bronze artifact, run Pre-VEE within RAM cap, and write Silver/Quarantine."""
    now_utc = clock()
    original_batch: BatchManifest | None = None
    if batch_manifest_repo is not None:
        original_batch = await batch_manifest_repo.get_by_id(cmd.target_id)

    bronze_uri = cmd.artifact_uri or (
        original_batch.bronze_uri if original_batch is not None else None
    )
    if not bronze_uri or not bronze_uri.strip():
        raise_temporal_non_retryable_error(
            code="BRONZE_ARTIFACT_MISSING",
            message=f"No Bronze artifact URI found for target '{cmd.target_id}'.",
        )
    bronze_uri = bronze_uri.strip()

    exists_res = await object_storage.exists(bronze_uri)
    if exists_res.is_err:
        raise_temporal_for_domain_error(exists_res.unwrap_err())
    if not exists_res.unwrap():
        raise_temporal_non_retryable_error(
            code="REPLAY_ARTIFACT_NOT_FOUND",
            message=f"Object Storage artifact '{bronze_uri}' does not exist.",
        )

    stream_res = await object_storage.open_read_stream(bronze_uri)
    if stream_res.is_err:
        raise_temporal_for_domain_error(stream_res.unwrap_err())

    codec = StorageCodec.detect_from_uri(bronze_uri)
    limits = DecompressionLimits()
    hasher = hashlib.sha256()
    bronze_bytes_count = 0
    raw_stream = stream_res.unwrap()

    async def _hashing_stream() -> AsyncIterator[bytes]:
        nonlocal bronze_bytes_count
        async for chunk in raw_stream:
            hasher.update(chunk)
            bronze_bytes_count += len(chunk)
            yield chunk

    temp_binary: BinaryIO = await asyncio.to_thread(tempfile.TemporaryFile, "w+b")
    try:
        decomp_iter = StorageCodec.iter_decompress_stream(
            _hashing_stream(),
            codec,
            max_output_bytes=limits.max_output_bytes,
            max_compression_ratio=limits.max_compression_ratio,
        )
        chunk_idx = 0
        async with contextlib.aclosing(decomp_iter):
            async for decomp_res in decomp_iter:
                if decomp_res.is_err:
                    raise_temporal_for_domain_error(decomp_res.unwrap_err())
                await asyncio.to_thread(temp_binary.write, decomp_res.unwrap())
                chunk_idx += 1
                if activity.in_activity() and chunk_idx % 16 == 0:
                    activity.heartbeat(f"bronze_decompress:{chunk_idx}:{bronze_bytes_count}")

        bronze_sha256 = hasher.hexdigest()
        vendor_raw = (
            original_batch.hes_vendor
            if original_batch is not None
            else (
                str(cmd.payload_override.get("hes_vendor"))
                if cmd.payload_override and isinstance(cmd.payload_override.get("hes_vendor"), str)
                else DEFAULT_REPLAY_HES_VENDOR
            )
        )
        endpoint_key = (
            original_batch.hes_endpoint_key if original_batch is not None else "replay-local"
        )
        replay_batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)
        ingest_ctx = BatchIngestContext(
            batch_id=replay_batch_id,
            hes_vendor=parse_vendor_slug(vendor_raw),
            hes_endpoint_key=endpoint_key,
            source_filename=bronze_uri.rsplit("/", 1)[-1],
            correlation_id=cmd.correlation_id,
            partition_date_utc=now_utc,
            original_batch_id=original_batch.id if original_batch is not None else cmd.target_id,
        )

        parser_res = parser_registry.resolve(ingest_ctx.hes_vendor)
        if parser_res.is_err:
            raise_temporal_for_domain_error(parser_res.unwrap_err())
        parser = parser_res.unwrap()

        if activity.in_activity():
            activity.heartbeat(f"bronze_parse:{replay_batch_id}")

        await asyncio.to_thread(temp_binary.seek, 0)
        stream_parse_res = await asyncio.to_thread(parser.parse_stream, temp_binary, ingest_ctx)
        if stream_parse_res.is_err:
            raise_temporal_for_domain_error(stream_parse_res.unwrap_err())

        def _drain() -> pa.Table:
            batches: list[pa.RecordBatch] = []
            accumulated_bytes = 0
            for batch in stream_parse_res.unwrap():
                accumulated_bytes += batch.nbytes
                if accumulated_bytes > max_decoded_table_bytes:
                    raise StreamPayloadLimitExceededError(
                        f"Decoded Bronze replay table ({accumulated_bytes} bytes) exceeds "
                        f"configured memory budget ({max_decoded_table_bytes} bytes)."
                    )
                batches.append(batch)
            return (
                pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
                if batches
                else empty_table(RAW_PARSED_SCHEMA)
            )

        try:
            raw_table = await asyncio.to_thread(_drain)
        except StreamPayloadLimitExceededError as exc:
            raise_temporal_for_domain_error(
                PayloadTooLargeError(
                    code="STREAM_PAYLOAD_LIMIT_EXCEEDED",
                    message=str(exc),
                    remediation_hint=(
                        "Split the oversized Bronze payload or inspect streaming parser limits."
                    ),
                )
            )
    finally:
        with contextlib.suppress(OSError):
            await asyncio.to_thread(temp_binary.close)

    if activity.in_activity():
        activity.heartbeat(f"bronze_pre_vee:{replay_batch_id}")

    serials = await asyncio.to_thread(extract_unique_serials, raw_table)
    assets_res = await RepositoryMeterAssetSnapshot(meter_asset_repo).load_assets_table(
        meter_serials=serials
    )
    if assets_res.is_err:
        raise_temporal_for_domain_error(assets_res.unwrap_err())

    vee_res = await asyncio.to_thread(
        pre_vee_engine.evaluate,
        raw_table,
        context=ingest_ctx,
        bronze_uri=bronze_uri,
        meter_assets=assets_res.unwrap(),
        now_utc=now_utc,
    )
    if vee_res.is_err:
        raise_temporal_for_domain_error(vee_res.unwrap_err())
    pre_vee = vee_res.unwrap()

    if activity.in_activity():
        activity.heartbeat(f"bronze_write_outputs:{replay_batch_id}")

    q_res = await silver_sink.write_quarantine(pre_vee.quarantine_table, ingest_ctx)
    if q_res.is_err:
        raise_temporal_for_domain_error(q_res.unwrap_err())
    quarantine_uri = q_res.unwrap()

    s_res = await silver_sink.write_silver(pre_vee.silver_table, ingest_ctx)
    if s_res.is_err:
        raise_temporal_for_domain_error(s_res.unwrap_err())
    silver_receipt = s_res.unwrap()

    if batch_manifest_repo is not None:
        replay_sha = hashlib.sha256(
            f"{bronze_sha256}:replay:{replay_batch_id}".encode()
        ).hexdigest()
        init_res = BatchManifest.received(
            batch_id=replay_batch_id,
            hes_vendor=vendor_raw.strip().lower(),
            hes_endpoint_key=endpoint_key,
            bronze_uri=bronze_uri,
            bronze_sha256=replay_sha,
            bronze_bytes=bronze_bytes_count,
            raw_row_count=pre_vee.counts.raw_row_count,
            received_at_utc=now_utc,
            correlation_id=cmd.correlation_id,
        )
        if init_res.is_ok:
            proc_res = init_res.unwrap().mark_processing()
            if proc_res.is_ok:
                norm_res = proc_res.unwrap().mark_normalized(
                    silver_uri=silver_receipt.silver_uri,
                    quarantine_uri=quarantine_uri,
                    valid_row_count=pre_vee.counts.valid_row_count,
                    quarantined_row_count=pre_vee.counts.quarantined_row_count,
                    duplicate_row_count=pre_vee.counts.duplicate_row_count,
                    normalized_at_utc=now_utc,
                )
                if norm_res.is_ok:
                    saved = await batch_manifest_repo.save(norm_res.unwrap())
                    if saved.is_err:
                        logger.error(
                            "bronze_replay_child_manifest_save_failed",
                            batch_id=replay_batch_id,
                            error_code=saved.unwrap_err().code,
                            error_message=scrub_string_value(saved.unwrap_err().message),
                        )

    return ReplayWorkflowOutcomeDto(
        replay_kind=ReplayKind.BRONZE_REPLAY.value,
        target_id=cmd.target_id,
        status="COMPLETED",
        detail=(
            f"Reprocessed Bronze '{bronze_uri}' into batch '{replay_batch_id}': "
            f"{pre_vee.counts.valid_row_count} valid -> Silver, "
            f"{pre_vee.counts.quarantined_row_count} quarantined, "
            f"{pre_vee.counts.duplicate_row_count} duplicate"
        ),
        output_artifact_uri=silver_receipt.silver_uri or quarantine_uri,
        promoted_row_count=pre_vee.counts.valid_row_count,
    )
