"""Live RustFS/S3 Bronze WORM, SHA-256 bit-for-bit, and Byte-Range GET Layer-1 contract tests."""

from __future__ import annotations

import hashlib
import os
import secrets
from datetime import UTC, datetime

import pytest

from storage import StorageLayer
from storage.adapters import ObstoreObjectStorage

_LIVE_INFRA_ENABLED = os.environ.get("INTEGRENA_LIVE_INFRA_TESTS") == "1"


def _build_live_storage() -> ObstoreObjectStorage:
    return ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint=os.environ.get("INTEGRENA_OBJECT_STORE_ENDPOINT", "http://127.0.0.1:9000"),
        bucket=os.environ.get("INTEGRENA_OBJECT_STORE_BUCKET", "integrena-data"),
        access_key=os.environ.get("INTEGRENA_OBJECT_STORE_ACCESS_KEY", "integrena_local"),
        secret_key=os.environ.get("INTEGRENA_OBJECT_STORE_SECRET_KEY", "integrena_local_secret"),
        allow_http=True,
        region=os.environ.get("INTEGRENA_OBJECT_STORE_REGION", "us-east-1"),
    )


@pytest.mark.integration
@pytest.mark.skipif(
    not _LIVE_INFRA_ENABLED,
    reason="Set INTEGRENA_LIVE_INFRA_TESTS=1 to run live RustFS/S3 contract tests.",
)
@pytest.mark.asyncio
async def test_s3_bronze_worm_roundtrip_byte_range_live() -> None:
    store = _build_live_storage()
    tag = secrets.token_hex(6)
    payload = (f"HEADER-{tag}|" + ("PAYLOAD-DATA-BLOCK-" * 200) + f"|END-{tag}").encode("utf-8")
    expected_sha = hashlib.sha256(payload).hexdigest()

    put_res = await store.put_partitioned(
        layer=StorageLayer.BRONZE,
        stream_name="platform-contract-probe",
        batch_id=f"batch-{tag}",
        data=payload,
        extension="txt",
        content_type="text/plain",
        partition_date_utc=datetime(2026, 12, 29, 4, 0, tzinfo=UTC),
    )
    assert put_res.is_ok, f"RustFS Bronze put failed: {put_res.unwrap_err()}"
    uri = put_res.unwrap()

    # Full read must match original bytes bit-for-bit (SHA-256)
    got_res = await store.get_bytes(uri)
    assert got_res.is_ok, f"RustFS get_bytes failed: {got_res.unwrap_err()}"
    got_bytes = got_res.unwrap()
    assert hashlib.sha256(got_bytes).hexdigest() == expected_sha
    assert got_bytes == payload

    # Byte-range GET must return exact window for <2s support payload inspection
    slice_res = await store.get_byte_range(uri, offset=0, length=len(f"HEADER-{tag}"))
    assert slice_res.is_ok, f"RustFS get_byte_range failed: {slice_res.unwrap_err()}"
    assert slice_res.unwrap() == f"HEADER-{tag}".encode()

    # Missing object must fail cleanly with NOT_FOUND error (never crash)
    missing_res = await store.get_bytes(f"{uri}.does-not-exist")
    assert missing_res.is_err
