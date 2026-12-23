"""Pure unit tests for storage.bronze.archive_bronze_payload."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import cast

import pytest

from seedwork import DomainError, Result, TransientError
from storage import (
    BronzeArchiveErrorCode,
    CompressionCodec,
    ObjectStoragePort,
    StorageLayer,
    archive_bronze_payload,
)


class _StubObjectStorage:
    def __init__(self, *, fail_put: bool = False) -> None:
        self.fail_put = fail_put
        self.calls: list[dict[str, object]] = []

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str = "bin",
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        if self.fail_put:
            return Result.fail(
                TransientError(
                    code="STORAGE_PUT_FAILED",
                    message="Object storage unreachable.",
                    remediation_hint="Verify storage endpoint.",
                )
            )
        self.calls.append(
            {
                "layer": layer,
                "stream_name": stream_name,
                "batch_id": batch_id,
                "data": data,
                "extension": extension,
                "compression": compression,
                "content_type": content_type,
                "partition_date_utc": partition_date_utc,
            }
        )
        return Result.ok(f"s3://cell/{layer.value}/{stream_name}/{batch_id}.{extension}")


@pytest.mark.asyncio
async def test_archive_bronze_payload_persists_bronze_with_sha256() -> None:
    stub = _StubObjectStorage()
    raw = b'[{"success":true,"records":[]}]'
    ts = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)

    res = await archive_bronze_payload(
        cast(ObjectStoragePort, stub),
        stream_name="partner_ingest",
        batch_id="ig_bat_123",
        payload_bytes=raw,
        partition_date_utc=ts,
    )

    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.uri == "s3://cell/bronze/partner_ingest/ig_bat_123.json"
    assert receipt.payload_sha256 == hashlib.sha256(raw).hexdigest()
    assert receipt.payload_bytes == len(raw)
    assert stub.calls[0]["layer"] is StorageLayer.BRONZE
    assert stub.calls[0]["partition_date_utc"] == ts


@pytest.mark.asyncio
async def test_archive_bronze_payload_rejects_blank_identifiers() -> None:
    stub = _StubObjectStorage()
    res = await archive_bronze_payload(
        cast(ObjectStoragePort, stub),
        stream_name="   ",
        batch_id="ig_bat_123",
        payload_bytes=b"{}",
    )
    assert res.is_err
    assert res.unwrap_err().code == BronzeArchiveErrorCode.INVALID_BRONZE_ARCHIVE_KEY.value


@pytest.mark.asyncio
async def test_archive_bronze_payload_rejects_blank_extension() -> None:
    stub = _StubObjectStorage()
    res = await archive_bronze_payload(
        cast(ObjectStoragePort, stub),
        stream_name="partner_ingest",
        batch_id="ig_bat_123",
        payload_bytes=b"{}",
        extension=" . ",
    )
    assert res.is_err
    assert res.unwrap_err().code == BronzeArchiveErrorCode.INVALID_BRONZE_EXTENSION.value


@pytest.mark.asyncio
async def test_archive_bronze_payload_rejects_naive_timestamp() -> None:
    stub = _StubObjectStorage()
    res = await archive_bronze_payload(
        cast(ObjectStoragePort, stub),
        stream_name="partner_ingest",
        batch_id="ig_bat_123",
        payload_bytes=b"{}",
        partition_date_utc=datetime(2026, 11, 1, 12, 0),
    )
    assert res.is_err


@pytest.mark.asyncio
async def test_archive_bronze_payload_propagates_storage_error() -> None:
    stub = _StubObjectStorage(fail_put=True)
    res = await archive_bronze_payload(
        cast(ObjectStoragePort, stub),
        stream_name="partner_ingest",
        batch_id="ig_bat_123",
        payload_bytes=b"{}",
    )
    assert res.is_err
    assert res.unwrap_err().code == "STORAGE_PUT_FAILED"
