"""Reusable Bronze WORM raw payload archiver (SHA-256 + deterministic partitioned URI)."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from seedwork import DomainError, Result, ValidationError, require_aware_utc, utc_now
from storage.ports import CompressionCodec, ObjectStoragePort, StorageLayer


class BronzeArchiveErrorCode(StrEnum):
    """Typed error codes returned by ``archive_bronze_payload``."""

    INVALID_BRONZE_ARCHIVE_KEY = "INVALID_BRONZE_ARCHIVE_KEY"
    INVALID_BRONZE_EXTENSION = "INVALID_BRONZE_EXTENSION"


@dataclass(frozen=True)
class BronzeArchiveReceipt:
    """Immutable receipt for one Bronze WORM payload persisted to Object Storage."""

    uri: str
    payload_sha256: str
    payload_bytes: int


async def archive_bronze_payload(
    object_storage: ObjectStoragePort,
    *,
    stream_name: str,
    batch_id: str,
    payload_bytes: bytes,
    extension: str = "json",
    content_type: str = "application/json",
    compression: CompressionCodec = CompressionCodec.NONE,
    partition_date_utc: datetime | None = None,
) -> Result[BronzeArchiveReceipt, DomainError]:
    """Compute SHA-256 and persist immutable raw payload bytes to ``StorageLayer.BRONZE``."""
    clean_stream = stream_name.strip()
    clean_batch = batch_id.strip()
    if not clean_stream or not clean_batch:
        return Result.fail(
            ValidationError(
                code=BronzeArchiveErrorCode.INVALID_BRONZE_ARCHIVE_KEY.value,
                message="Bronze archive requires non-empty stream_name and batch_id.",
                remediation_hint="Provide deterministic stream_name and batch_id identifiers.",
            )
        )
    clean_ext = extension.strip().lstrip(".")
    if not clean_ext:
        return Result.fail(
            ValidationError(
                code=BronzeArchiveErrorCode.INVALID_BRONZE_EXTENSION.value,
                message="Bronze archive requires a non-empty file extension.",
                remediation_hint="Specify a valid file extension such as 'json', 'xml', or 'csv'.",
            )
        )
    effective_ts: datetime
    if partition_date_utc is not None:
        ts_err = require_aware_utc(partition_date_utc, "partition_date_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        effective_ts = partition_date_utc.astimezone(UTC)
    else:
        effective_ts = utc_now()

    digest = hashlib.sha256(payload_bytes).hexdigest()
    put_res = await object_storage.put_partitioned(
        layer=StorageLayer.BRONZE,
        stream_name=clean_stream,
        batch_id=clean_batch,
        data=payload_bytes,
        extension=clean_ext,
        compression=compression,
        content_type=content_type,
        partition_date_utc=effective_ts,
    )
    if put_res.is_err:
        return Result.fail(put_res.unwrap_err())
    return Result.ok(
        BronzeArchiveReceipt(
            uri=put_res.unwrap(),
            payload_sha256=digest,
            payload_bytes=len(payload_bytes),
        )
    )


__all__ = ["BronzeArchiveErrorCode", "BronzeArchiveReceipt", "archive_bronze_payload"]
