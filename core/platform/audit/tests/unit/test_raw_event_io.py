"""Unit tests for industry-agnostic RawEventAudit Claim-Check payload & normalization helpers."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime

import pytest

from audit import (
    RawEventAudit,
    RawEventStatus,
    load_raw_event_json_payload,
    mark_raw_event_normalized_best_effort,
)
from audit.stream_archive.ports import ColdBundleAttachment
from seedwork import DomainError, Result
from storage import CompressionCodec, ObjectNotFoundError, StorageLayer, StoredObjectMeta

_T0 = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)


class _InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: dict[str, RawEventAudit] = {}

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.events.get(event_id)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        _ = payload_sha256
        return None

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        for ev in events:
            self.events[ev.id] = ev
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]:
        return Result.ok(len(attachments))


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
        return res if res.is_err else Result.ok(res.unwrap()[offset : offset + length])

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
async def test_load_raw_event_json_payload_handles_inline_bronze_normalizes() -> None:
    repo = _InMemoryRawEventRepo()
    storage = _InMemoryStorage()
    storage.blobs["bronze/evt-1.json"] = b'{"hello":"world"}'

    ev = RawEventAudit.received(
        source_system="acme",
        event_type="acme.command",
        payload_sha256="a" * 64,
        payload_bytes=17,
        received_at_utc=_T0,
        bronze_uri="bronze/evt-1.json",
        correlation_id="corr-1",
    ).unwrap()
    repo.events[ev.id] = ev

    loaded = await load_raw_event_json_payload(repo, storage, raw_event_id=ev.id)
    assert loaded.is_ok
    found_ev, payload = loaded.unwrap()
    assert found_ev is not None and found_ev.id == ev.id
    assert payload == {"hello": "world"}

    await mark_raw_event_normalized_best_effort(repo, ev.id, now_utc=_T0)
    assert repo.events[ev.id].status is RawEventStatus.NORMALIZED
