"""Tiered payload reader: Inline JSONB -> Cold .igb Byte-Range -> Full Bronze -> Hot Kafka Seek."""

from __future__ import annotations

import json
from typing import Literal

from audit.stream_archive.bundle_codec import decode_bundle_slice, deserialize_tap_frame_json
from audit.stream_archive.ports import (
    BundleCodec,
    PayloadReadSource,
    ResolvedAuditPayload,
    TieredPayloadReaderPort,
    parse_hot_audit_ref,
)
from pubsub.ports import MessageSeekReaderPort
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError
from storage.ports import ObjectStoragePort


def _try_parse_json(raw: bytes) -> JsonDict | list[object] | None:
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if isinstance(parsed, (dict, list)):
        return parsed
    return None


class TieredAuditPayloadReader(TieredPayloadReaderPort):
    """Resolves untouched raw payloads across DB JSONB, RustFS packed bundles, and hot Kafka."""

    def __init__(
        self,
        *,
        object_storage: ObjectStoragePort | None = None,
        seek_reader: MessageSeekReaderPort | None = None,
        seek_timeout_seconds: float = 2.0,
    ) -> None:
        self._storage = object_storage
        self._seek_reader = seek_reader
        self._seek_timeout_seconds = seek_timeout_seconds

    async def read_inbound_payload(
        self,
        *,
        inline_json: JsonDict | None,
        bronze_uri: str | None,
        bronze_byte_offset: int | None = None,
        bronze_byte_length: int | None = None,
        bronze_codec: str | None = None,
        bronze_frame_sha256: str | None = None,
        payload_hot_ref: str | None = None,
    ) -> Result[ResolvedAuditPayload, DomainError]:
        return await self._resolve(
            side="inbound",
            inline_json=inline_json,
            object_uri=bronze_uri,
            byte_offset=bronze_byte_offset,
            byte_length=bronze_byte_length,
            codec_raw=bronze_codec,
            frame_sha256=bronze_frame_sha256,
            payload_hot_ref=payload_hot_ref,
        )

    async def read_outbound_payload(
        self,
        *,
        inline_json: JsonDict | None,
        outbound_payload_uri: str | None,
        outbound_byte_offset: int | None = None,
        outbound_byte_length: int | None = None,
        outbound_codec: str | None = None,
        outbound_frame_sha256: str | None = None,
        payload_hot_ref: str | None = None,
    ) -> Result[ResolvedAuditPayload, DomainError]:
        return await self._resolve(
            side="outbound",
            inline_json=inline_json,
            object_uri=outbound_payload_uri,
            byte_offset=outbound_byte_offset,
            byte_length=outbound_byte_length,
            codec_raw=outbound_codec,
            frame_sha256=outbound_frame_sha256,
            payload_hot_ref=payload_hot_ref,
        )

    async def _resolve(
        self,
        *,
        side: Literal["inbound", "outbound"],
        inline_json: JsonDict | None,
        object_uri: str | None,
        byte_offset: int | None,
        byte_length: int | None,
        codec_raw: str | None,
        frame_sha256: str | None,
        payload_hot_ref: str | None,
    ) -> Result[ResolvedAuditPayload, DomainError]:
        if inline_json is not None:
            raw = json.dumps(inline_json, separators=(",", ":"), sort_keys=True).encode("utf-8")
            return Result.ok(
                ResolvedAuditPayload(
                    payload_bytes=raw,
                    payload_json=inline_json,
                    read_source=PayloadReadSource.INLINE_DB,
                )
            )

        clean_uri = object_uri.strip() if object_uri and object_uri.strip() else None
        if clean_uri is not None and byte_offset is not None and byte_length is not None:
            return await self._read_cold_bundle_slice(
                side=side,
                uri=clean_uri,
                offset=byte_offset,
                length=byte_length,
                codec_raw=codec_raw,
                frame_sha256=frame_sha256,
            )

        if clean_uri is not None:
            if self._storage is None:
                return Result.fail(
                    NotFoundError(
                        code="OBJECT_STORAGE_UNAVAILABLE",
                        message="Object storage adapter is not configured to read Bronze payload.",
                        remediation_hint="Configure ObjectStoragePort on the API runtime.",
                    )
                )
            raw_res = await self._storage.get_bytes(clean_uri)
            if raw_res.is_err:
                return Result.fail(raw_res.unwrap_err())
            raw = raw_res.unwrap()
            return Result.ok(
                ResolvedAuditPayload(
                    payload_bytes=raw,
                    payload_json=_try_parse_json(raw),
                    read_source=PayloadReadSource.COLD_OBJECT_FULL,
                )
            )

        clean_hot = payload_hot_ref.strip() if payload_hot_ref and payload_hot_ref.strip() else None
        if clean_hot is not None:
            return await self._read_hot_kafka_ref(side=side, hot_ref_uri=clean_hot)

        return Result.fail(
            NotFoundError(
                code="AUDIT_PAYLOAD_REFERENCE_MISSING",
                message="Record has no inline JSON, RustFS bundle URI, or hot Kafka offset ref.",
                remediation_hint="Verify audit persistence configuration for this ingestion lane.",
            )
        )

    async def _read_cold_bundle_slice(
        self,
        *,
        side: Literal["inbound", "outbound"],
        uri: str,
        offset: int,
        length: int,
        codec_raw: str | None,
        frame_sha256: str | None,
    ) -> Result[ResolvedAuditPayload, DomainError]:
        if self._storage is None:
            return Result.fail(
                NotFoundError(
                    code="OBJECT_STORAGE_UNAVAILABLE",
                    message="Object storage adapter is not configured to read archive bundle.",
                    remediation_hint="Configure ObjectStoragePort on the API runtime.",
                )
            )
        try:
            codec = BundleCodec((codec_raw or BundleCodec.ZLIB.value).strip().upper())
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BUNDLE_CODEC",
                    message=f"Unsupported archive bundle codec '{codec_raw}': {exc}",
                    remediation_hint="Use a supported BundleCodec value (ZLIB or NONE).",
                )
            )
        slice_res = await self._storage.get_byte_range(uri, offset=offset, length=length)
        if slice_res.is_err:
            return Result.fail(slice_res.unwrap_err())
        frame_res = decode_bundle_slice(
            slice_res.unwrap(),
            codec=codec,
            expected_sha256=frame_sha256,
        )
        if frame_res.is_err:
            return Result.fail(frame_res.unwrap_err())
        frame = frame_res.unwrap()
        chosen = frame.inbound_bytes if side == "inbound" else frame.outbound_bytes
        if chosen is None:
            return Result.fail(
                NotFoundError(
                    code="AUDIT_FRAME_SIDE_MISSING",
                    message=f"Archive frame for '{frame.trace_id}' has no {side} payload.",
                    remediation_hint="Verify the workflow stage persisted a payload for this side.",
                )
            )
        return Result.ok(
            ResolvedAuditPayload(
                payload_bytes=chosen,
                payload_json=_try_parse_json(chosen),
                read_source=PayloadReadSource.COLD_OBJECT_RANGE,
                transform_meta=frame.transform_meta,
            )
        )

    async def _read_hot_kafka_ref(
        self, *, side: Literal["inbound", "outbound"], hot_ref_uri: str
    ) -> Result[ResolvedAuditPayload, DomainError]:
        if self._seek_reader is None:
            return Result.fail(
                NotFoundError(
                    code="KAFKA_SEEK_READER_UNAVAILABLE",
                    message="Kafka offset seek reader is not configured for live hot-tier reads.",
                    remediation_hint="Wait up to 60s for RustFS compaction or wire MessageSeekReaderPort.",
                )
            )
        ref_res = parse_hot_audit_ref(hot_ref_uri)
        if ref_res.is_err:
            return Result.fail(ref_res.unwrap_err())
        hot_ref = ref_res.unwrap()
        msg_res = await self._seek_reader.read_at_offset(
            topic=hot_ref.topic,
            partition=hot_ref.partition,
            offset=hot_ref.offset,
            timeout_seconds=self._seek_timeout_seconds,
        )
        if msg_res.is_err:
            return Result.fail(msg_res.unwrap_err())
        frame_res = deserialize_tap_frame_json(msg_res.unwrap().payload_bytes)
        if frame_res.is_err:
            return Result.fail(frame_res.unwrap_err())
        frame = frame_res.unwrap()
        chosen = frame.inbound_bytes if side == "inbound" else frame.outbound_bytes
        if chosen is None:
            return Result.fail(
                NotFoundError(
                    code="AUDIT_FRAME_SIDE_MISSING",
                    message=f"Hot audit frame for '{frame.trace_id}' has no {side} payload.",
                    remediation_hint="Verify the stream tap captured a payload for this side.",
                )
            )
        return Result.ok(
            ResolvedAuditPayload(
                payload_bytes=chosen,
                payload_json=_try_parse_json(chosen),
                read_source=PayloadReadSource.HOT_KAFKA_SEEK,
                transform_meta=frame.transform_meta,
            )
        )


__all__ = ["TieredAuditPayloadReader"]
