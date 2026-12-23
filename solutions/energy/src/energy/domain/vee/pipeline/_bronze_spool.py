"""Streaming Bronze decompression spooling, SHA-256 hashing, and bounded Arrow batch draining."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import tempfile
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import pyarrow as pa
import structlog

from energy.domain.vee.ports.parsers import (
    StreamPayloadLimitExceededError,
    VendorParserRegistryPort,
)
from energy.domain.vee.ports.storage import BatchIngestContext
from energy.domain.vee.schemas.arrow_schemas import RAW_PARSED_SCHEMA, empty_table
from seedwork import DomainError, NotFoundError, PayloadTooLargeError, Result, TransientError
from storage.codecs import StorageCodec
from storage.ports import DecompressionLimits, ObjectNotFoundError, ObjectStoragePort

logger = structlog.get_logger(__name__)


class BatchMemoryLimitExceededError(Exception):
    """Internal signal raised when decoded raw batches exceed configured RAM budget."""


@dataclass(frozen=True)
class BronzeSpoolHandle:
    """Open temporary binary spool holding a decompressed Bronze object and its raw SHA-256."""

    temp_binary: BinaryIO
    bronze_sha256: str
    bronze_bytes: int


def _open_temp_spool(temp_dir: Path | None) -> BinaryIO:
    spool_dir = str(temp_dir) if temp_dir is not None else None
    return tempfile.TemporaryFile(mode="w+b", dir=spool_dir)


async def spool_and_hash_bronze(
    storage: ObjectStoragePort,
    *,
    bronze_uri: str,
    batch_id: str,
    limits: DecompressionLimits,
    temp_dir: Path | None,
) -> Result[BronzeSpoolHandle, DomainError]:
    """Stream one Bronze object, hash compressed bytes, and decompress into a temporary spool."""
    stream_res = await storage.open_read_stream(bronze_uri)
    if stream_res.is_err:
        err = stream_res.unwrap_err()
        if isinstance(err, ObjectNotFoundError):
            return Result.fail(
                NotFoundError(
                    code="BRONZE_OBJECT_NOT_FOUND",
                    message=err.message,
                    remediation_hint=err.remediation_hint,
                )
            )
        return Result.fail(err)

    codec = StorageCodec.detect_from_uri(bronze_uri)
    hasher = hashlib.sha256()
    bronze_bytes_count = 0
    raw_stream = stream_res.unwrap()

    async def _hashing_stream() -> AsyncIterator[bytes]:
        nonlocal bronze_bytes_count
        async for chunk in raw_stream:
            hasher.update(chunk)
            bronze_bytes_count += len(chunk)
            yield chunk

    try:
        temp_binary = await asyncio.to_thread(_open_temp_spool, temp_dir)
    except OSError as exc:
        logger.exception("bronze_batch_spool_open_failed", batch_id=batch_id)
        return Result.fail(
            TransientError(
                code="STORAGE_IO_ERROR",
                message=f"Failed to create Bronze spool file for '{bronze_uri}': {exc}",
                remediation_hint="Check worker temp directory disk space and permissions, then retry.",
            )
        )

    keep_open = False
    try:
        decomp_iter = StorageCodec.iter_decompress_stream(
            _hashing_stream(),
            codec,
            max_output_bytes=limits.max_output_bytes,
            max_compression_ratio=limits.max_compression_ratio,
        )
        try:
            async with contextlib.aclosing(decomp_iter):
                async for decomp_res in decomp_iter:
                    if decomp_res.is_err:
                        err = decomp_res.unwrap_err()
                        logger.error(
                            "bronze_batch_decompress_failed",
                            batch_id=batch_id,
                            bronze_uri=bronze_uri,
                            error_code=err.code,
                            error=err.message,
                        )
                        return Result.fail(err)
                    await asyncio.to_thread(temp_binary.write, decomp_res.unwrap())
        except OSError as exc:
            logger.exception("bronze_batch_spool_write_failed", batch_id=batch_id)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to write Bronze spool for '{bronze_uri}': {exc}",
                    remediation_hint="Check worker temp directory disk space, then retry.",
                )
            )

        keep_open = True
        return Result.ok(
            BronzeSpoolHandle(
                temp_binary=temp_binary,
                bronze_sha256=hasher.hexdigest(),
                bronze_bytes=bronze_bytes_count,
            )
        )
    finally:
        if not keep_open:
            with contextlib.suppress(OSError):
                await asyncio.to_thread(temp_binary.close)


def drain_parsed_batches(
    batch_iter: Iterator[pa.RecordBatch],
    *,
    max_table_bytes: int,
) -> pa.Table:
    """Drain parsed RecordBatches into a single RAW_PARSED_SCHEMA table within RAM budget."""
    batches: list[pa.RecordBatch] = []
    decoded_bytes = 0
    for batch in batch_iter:
        decoded_bytes += int(batch.nbytes)
        if decoded_bytes > max_table_bytes:
            raise BatchMemoryLimitExceededError(
                f"Decoded batch bytes ({decoded_bytes}) exceed safety limit "
                f"({max_table_bytes} bytes)."
            )
        batches.append(batch)
    return (
        pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
        if batches
        else empty_table(RAW_PARSED_SCHEMA)
    )


async def parse_spooled_bronze_table(
    parser_registry: VendorParserRegistryPort,
    temp_binary: BinaryIO,
    *,
    ctx: BatchIngestContext,
    bronze_uri: str,
    batch_id: str,
    chunk_size: int,
    max_decoded_table_bytes: int,
) -> Result[pa.Table, DomainError]:
    """Resolve the vendor parser, stream-parse the spooled Bronze payload, and bound RAM."""
    parser_res = parser_registry.resolve(ctx.hes_vendor)
    if parser_res.is_err:
        return Result.fail(parser_res.unwrap_err())
    parser = parser_res.unwrap()

    await asyncio.to_thread(temp_binary.seek, 0)
    stream_parse_res = await asyncio.to_thread(
        parser.parse_stream,
        temp_binary,
        ctx,
        chunk_size=chunk_size,
    )
    if stream_parse_res.is_err:
        return Result.fail(stream_parse_res.unwrap_err())

    try:
        raw_table = await asyncio.to_thread(
            drain_parsed_batches,
            stream_parse_res.unwrap(),
            max_table_bytes=max_decoded_table_bytes,
        )
    except StreamPayloadLimitExceededError as exc:
        logger.error(
            "bronze_batch_stream_payload_limit_exceeded",
            batch_id=batch_id,
            bronze_uri=bronze_uri,
            error_code=exc.code,
            error=str(exc),
        )
        return Result.fail(
            PayloadTooLargeError(
                code=exc.code,
                message=str(exc),
                remediation_hint="Split oversized Bronze Parquet drops or raise max_uncompressed_parquet_bytes.",
            )
        )
    except BatchMemoryLimitExceededError as exc:
        logger.error(
            "bronze_batch_memory_limit_exceeded",
            batch_id=batch_id,
            bronze_uri=bronze_uri,
            error=str(exc),
        )
        return Result.fail(
            PayloadTooLargeError(
                code="BATCH_MEMORY_LIMIT_EXCEEDED",
                message=str(exc),
                remediation_hint="Split oversized Bronze drops into smaller micro-batches or raise max_decoded_table_bytes.",
            )
        )
    return Result.ok(raw_table)
