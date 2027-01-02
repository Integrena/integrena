"""Unit tests for industry-agnostic Claim-Check JSON manifest helpers in storage."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime

import pytest

from seedwork import DomainError, Result
from storage import (
    CompressionCodec,
    ObjectNotFoundError,
    StorageLayer,
    StoredObjectMeta,
    get_json_manifest,
    get_json_object_shard,
    get_json_string_list,
    put_json_manifest,
    read_bounded_bytes,
    require_object_exists,
)


class _InMemoryStorage:
    def __init__(self) -> None:
        self.blobs: dict[str, bytes] = {}

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        data = self.blobs.get(uri)
        if data is None:
            return Result.fail(ObjectNotFoundError(code="OBJECT_NOT_FOUND", message=uri))
        return Result.ok(data)

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        res = await self.get_bytes(uri)
        if res.is_err:
            return res
        return Result.ok(res.unwrap()[offset : offset + length])

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]:
        res = await self.get_bytes(uri)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        payload = res.unwrap()

        async def _gen() -> AsyncIterator[bytes]:
            yield payload

        return Result.ok(_gen())

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]:
        _ = content_type
        self.blobs[uri] = data
        return Result.ok(uri)

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, content_type, partition_date_utc)
        uri = f"{layer.value}/{stream_name}/{batch_id}.{extension}"
        self.blobs[uri] = data
        return Result.ok(uri)

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(self.blobs.pop(uri, None) is not None)

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(uri in self.blobs)

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]:
        return Result.ok(tuple(k for k in self.blobs if k.startswith(prefix))[:limit])

    async def list_objects(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[StoredObjectMeta, ...], DomainError]:
        return Result.ok(
            tuple(
                StoredObjectMeta(path=k, size_bytes=len(v))
                for k, v in sorted(self.blobs.items())
                if k.startswith(prefix)
            )[:limit]
        )

    def build_partitioned_key(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        _ = (compression, partition_date_utc)
        return Result.ok(f"{layer.value}/{stream_name}/{batch_id}.{extension}")


@pytest.mark.unit
async def test_json_manifest_roundtrips_string_lists_shards() -> None:
    storage = _InMemoryStorage()
    assert (await put_json_manifest(storage, uri="m/ids.json", payload=[" A ", "", "B"])).is_ok
    strings = (await get_json_string_list(storage, uri="m/ids.json")).unwrap()
    assert strings == ["A", "B"]

    assert (
        await put_json_manifest(
            storage,
            uri="m/grouped.json",
            payload={"grp_a": [{"id": "1"}, {"id": "2"}, {"id": "3"}]},
        )
    ).is_ok
    assert (await get_json_manifest(storage, uri="m/grouped.json")).is_ok
    shard = (
        await get_json_object_shard(
            storage, uri="m/grouped.json", group_key="GRP_A", start_index=1, count=2
        )
    ).unwrap()
    assert shard == [{"id": "2"}, {"id": "3"}]


@pytest.mark.unit
async def test_json_object_shard_rejects_corrupt_missing_group_out_of_bounds() -> None:
    storage = _InMemoryStorage()
    storage.blobs["m/bad.json"] = b"{broken"
    storage.blobs["m/ok.json"] = b'{"grp_a":[{"id":"1"}]}'

    bad = await get_json_object_shard(
        storage,
        uri="m/bad.json",
        group_key="grp_a",
        start_index=0,
        count=1,
        manifest_error_code="BAD_MANIFEST",
    )
    assert bad.is_err and bad.unwrap_err().code == "BAD_MANIFEST"

    missing = await get_json_object_shard(
        storage,
        uri="m/ok.json",
        group_key="grp_missing",
        start_index=0,
        count=1,
        manifest_error_code="BAD_MANIFEST",
    )
    assert missing.is_err and missing.unwrap_err().code == "BAD_MANIFEST"

    oob = await get_json_object_shard(
        storage,
        uri="m/ok.json",
        group_key="grp_a",
        start_index=0,
        count=2,
        range_error_code="BAD_RANGE",
    )
    assert oob.is_err and oob.unwrap_err().code == "BAD_RANGE"


@pytest.mark.unit
async def test_read_bounded_bytes_enforces_budget_require_object_exists_validates() -> None:
    storage = _InMemoryStorage()
    storage.blobs["silver/ok.bin"] = b"1234"
    storage.blobs["silver/big.bin"] = b"x" * 16

    ok_bytes = await read_bounded_bytes(storage, uri="silver/ok.bin", max_bytes=8)
    assert ok_bytes.is_ok and ok_bytes.unwrap() == b"1234"

    too_big = await read_bounded_bytes(
        storage, uri="silver/big.bin", max_bytes=8, too_large_code="TOO_BIG"
    )
    assert too_big.is_err and too_big.unwrap_err().code == "TOO_BIG"

    exists_ok = await require_object_exists(storage, uri=" silver/ok.bin ")
    assert exists_ok.is_ok and exists_ok.unwrap() == "silver/ok.bin"

    missing = await require_object_exists(storage, uri="  ", missing_code="NO_URI")
    assert missing.is_err and missing.unwrap_err().code == "NO_URI"

    not_found = await require_object_exists(
        storage, uri="silver/missing.bin", not_found_code="GONE"
    )
    assert not_found.is_err and not_found.unwrap_err().code == "GONE"
