"""Shared protocol-compliant fakes for direct-ingest outage telemetry stream unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime

from audit import RawEventAudit
from energy.domain.models import UtilityTopic
from pubsub import ReceivedMessage
from seedwork import DomainError, Result, TransientError
from storage import (
    CompressionCodec,
    ObjectNotFoundError,
    StorageLayer,
    StoredObjectMeta,
    build_partitioned_key,
)
from strace import TraceEvent, TraceLineageItemDTO, TraceRecordLink, TraceStatus


def make_outage_messages(
    payloads: Sequence[tuple[int, int, bytes, str]],
    *,
    headers: Mapping[str, str] | None = None,
) -> tuple[ReceivedMessage, ...]:
    now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    hdrs = dict(headers) if headers else {}
    return tuple(
        ReceivedMessage(
            topic=UtilityTopic.OUTAGES_REALTIME.value,
            ack_token=f"{partition}:{offset}",
            key=key,
            payload_bytes=payload_bytes,
            headers=hdrs,
            timestamp_utc=now,
            message_id=f"msg-{offset}",
            partition=partition,
            offset=offset,
        )
        for partition, offset, payload_bytes, key in payloads
    )


class InMemoryRawEventAuditRepo:
    """Protocol-compliant RawEventAuditRepositoryPort fake for stream tests."""

    def __init__(self, *, fail_on_save_call: int | None = None) -> None:
        self.by_id: dict[str, RawEventAudit] = {}
        self.by_dedup: dict[tuple[str, str, str], RawEventAudit] = {}
        self._fail_on_save_call = fail_on_save_call
        self.save_calls = 0

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.by_id.get(event_id)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((ev for ev in self.by_id.values() if ev.payload_sha256 == payload_sha256), None)

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return self.by_dedup.get((source_system, event_type, external_dedup_key))

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                ev
                for ev in self.by_id.values()
                if ev.source_system == source_system and ev.external_dedup_key == external_dedup_key
            ),
            None,
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.save_calls += 1
        if self._fail_on_save_call is not None and self.save_calls == self._fail_on_save_call:
            return Result.fail(
                TransientError(code="AUDIT_DB_BUSY", message="raw_event_audit table unavailable")
            )
        self.by_id[event.id] = event
        if event.external_dedup_key:
            self.by_dedup[(event.source_system, event.event_type, event.external_dedup_key)] = event
        return Result.ok(event)

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        for ev in events:
            res = await self.save(ev)
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[object]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


class InMemoryTraceRepo:
    """Protocol-compliant TraceRepositoryPort fake capturing emitted TraceEvents."""

    def __init__(self, *, fail_save: bool = False) -> None:
        self.events: list[TraceEvent] = []
        self._fail_save = fail_save

    async def list_trace_events(self, trace_id: str) -> list[TraceEvent]:
        return [ev for ev in self.events if ev.trace_id == trace_id]

    async def list_trace_events_by_trace_ids(
        self, trace_ids: Sequence[str]
    ) -> dict[str, list[TraceEvent]]:
        return {tid: [ev for ev in self.events if ev.trace_id == tid] for tid in trace_ids}

    async def save_trace_event(self, event: TraceEvent) -> Result[None, DomainError]:
        if self._fail_save:
            raise RuntimeError("trace store offline")
        self.events.append(event)
        return Result.ok(None)

    async def save_all_trace_events(self, events: Sequence[TraceEvent]) -> None:
        if self._fail_save:
            raise RuntimeError("trace store offline")
        self.events.extend(events)

    async def resolve_root_trace_id(self, trace_id: str) -> str:
        return trace_id

    async def get_trace_lineage(self, trace_id: str) -> list[TraceLineageItemDTO]:
        _ = trace_id
        return []

    async def find_traces_by_correlation_id(
        self, correlation_id: str, *, limit: int = 50
    ) -> list[TraceLineageItemDTO]:
        _ = (correlation_id, limit)
        return []

    async def list_recent_traces(
        self,
        *,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        limit: int = 50,
    ) -> list[TraceLineageItemDTO]:
        _ = (status, min_replay_count, limit)
        return []


class InMemoryTraceRecordLinkRepo:
    """Protocol-compliant TraceRecordLinkRepositoryPort fake capturing bulk-upserted links."""

    def __init__(self, *, fail_retryable: bool = False) -> None:
        self.links: list[TraceRecordLink] = []
        self._fail_retryable = fail_retryable

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        if self._fail_retryable:
            return Result.fail(
                TransientError(code="TRACE_LINK_DB_BUSY", message="connection pool exhausted")
            )
        self.links.extend(links)
        return Result.ok(len(links))

    async def list_by_trace_id(
        self, trace_id: str, *, limit: int = 200, offset: int = 0
    ) -> list[TraceRecordLink]:
        matched = [link for link in self.links if link.trace_id == trace_id]
        return matched[offset : offset + limit]

    async def count_by_trace_id(self, trace_id: str) -> int:
        return sum(1 for link in self.links if link.trace_id == trace_id)

    async def list_by_record(
        self, entity_key: str, record_id: str, *, limit: int = 20
    ) -> list[TraceRecordLink]:
        return [
            link
            for link in self.links
            if link.entity_key == entity_key and link.record_id == record_id
        ][:limit]


class InMemoryBronzeStorage:
    """Protocol-compliant ObjectStoragePort fake supporting Bronze S3 spill verification."""

    def __init__(self, *, fail_put: bool = False) -> None:
        self.objects: dict[str, bytes] = {}
        self._fail_put = fail_put

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        raw = self.objects.get(uri)
        if raw is None:
            return Result.fail(ObjectNotFoundError(message="missing", object_uri=uri))
        return Result.ok(raw)

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]:
        raw = self.objects.get(uri)
        if raw is None:
            return Result.fail(ObjectNotFoundError(message="missing", object_uri=uri))
        return Result.ok(raw[offset : offset + length])

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]:
        raw = self.objects.get(uri)
        if raw is None:
            return Result.fail(ObjectNotFoundError(message="missing", object_uri=uri))

        async def _iter() -> AsyncIterator[bytes]:
            yield raw

        return Result.ok(_iter())

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]:
        _ = content_type
        if self._fail_put:
            return Result.fail(TransientError(code="S3_UNAVAILABLE", message="bucket unreachable"))
        self.objects[uri] = data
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
        _ = content_type
        if self._fail_put:
            return Result.fail(TransientError(code="S3_UNAVAILABLE", message="bucket unreachable"))
        key_res = self.build_partitioned_key(
            layer=layer,
            stream_name=stream_name,
            batch_id=batch_id,
            extension=extension,
            compression=compression,
            partition_date_utc=partition_date_utc,
        )
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        uri = f"s3://integrena/{key_res.unwrap()}"
        self.objects[uri] = data
        return Result.ok(uri)

    async def delete(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(self.objects.pop(uri, None) is not None)

    async def exists(self, uri: str) -> Result[bool, DomainError]:
        return Result.ok(uri in self.objects)

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]:
        return Result.ok(tuple(k for k in sorted(self.objects) if k.startswith(prefix))[:limit])

    async def list_objects(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[StoredObjectMeta, ...], DomainError]:
        return Result.ok(
            tuple(
                StoredObjectMeta(path=k, size_bytes=len(self.objects[k]))
                for k in sorted(self.objects)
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
        return build_partitioned_key(
            layer=layer,
            stream_name=stream_name,
            batch_id=batch_id,
            extension=extension,
            compression=compression,
            partition_date_utc=partition_date_utc,
        )


__all__ = [
    "InMemoryBronzeStorage",
    "InMemoryRawEventAuditRepo",
    "InMemoryTraceRecordLinkRepo",
    "InMemoryTraceRepo",
    "make_outage_messages",
]
