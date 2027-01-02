"""Pure domain DTOs, URI codecs, and hexagonal Ports for tiered stream payload auditing."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol

from seedwork import DomainError, JsonDict, Result, ValidationError, is_valid_sha256

_HOT_REF_RE = re.compile(r"\Akafka://([A-Za-z0-9._-]{1,249})/(\d+)@(\d+)\Z")


class BundleCodec(StrEnum):
    """Per-record compression codec stored inside packed ``.igb`` archive bundles."""

    NONE = "NONE"
    ZLIB = "ZLIB"


class PayloadReadSource(StrEnum):
    """Exact storage tier that served a Support payload inspection or replay request."""

    INLINE_DB = "INLINE_DB"
    COLD_OBJECT_RANGE = "COLD_OBJECT_RANGE"
    COLD_OBJECT_FULL = "COLD_OBJECT_FULL"
    HOT_KAFKA_SEEK = "HOT_KAFKA_SEEK"


@dataclass(frozen=True, slots=True)
class HotAuditRef:
    """Direct Kafka offset coordinate pointing to a live audit tap frame before compaction."""

    topic: str
    partition: int
    offset: int

    def __post_init__(self) -> None:
        if not self.topic.strip():
            raise ValueError("HotAuditRef.topic must be non-empty")
        if isinstance(self.partition, bool) or self.partition < 0:
            raise ValueError("HotAuditRef.partition must be >= 0")
        if isinstance(self.offset, bool) or self.offset < 0:
            raise ValueError("HotAuditRef.offset must be >= 0")

    def to_uri(self) -> str:
        return format_hot_audit_ref(topic=self.topic, partition=self.partition, offset=self.offset)


def format_hot_audit_ref(*, topic: str, partition: int, offset: int) -> str:
    """Format a canonical ``kafka://<topic>/<partition>@<offset>`` hot audit pointer."""
    clean_topic = topic.strip()
    if not clean_topic or "/" in clean_topic or "@" in clean_topic:
        raise ValueError(f"Invalid hot audit topic: '{topic}'")
    if isinstance(partition, bool) or partition < 0:
        raise ValueError("partition must be >= 0")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError("offset must be >= 0")
    return f"kafka://{clean_topic}/{partition}@{offset}"


def parse_hot_audit_ref(ref: str) -> Result[HotAuditRef, DomainError]:
    """Parse and validate a canonical ``kafka://<topic>/<partition>@<offset>`` hot audit URI."""
    match = _HOT_REF_RE.fullmatch((ref or "").strip())
    if match is None:
        return Result.fail(
            ValidationError(
                code="INVALID_HOT_AUDIT_REF",
                message=f"Malformed hot audit reference '{ref}'.",
                remediation_hint="Expected 'kafka://<topic>/<partition>@<offset>'.",
            )
        )
    return Result.ok(
        HotAuditRef(
            topic=match.group(1),
            partition=int(match.group(2)),
            offset=int(match.group(3)),
        )
    )


@dataclass(frozen=True, slots=True)
class ColdBundleRef:
    """Exact byte-range slice locating one independently compressed frame inside an ``.igb`` bundle."""

    bundle_uri: str
    byte_offset: int
    byte_length: int
    codec: BundleCodec
    frame_sha256: str

    def __post_init__(self) -> None:
        if not self.bundle_uri.strip():
            raise ValueError("ColdBundleRef.bundle_uri must be non-empty")
        if isinstance(self.byte_offset, bool) or self.byte_offset < 0:
            raise ValueError("ColdBundleRef.byte_offset must be >= 0")
        if isinstance(self.byte_length, bool) or self.byte_length <= 0:
            raise ValueError("ColdBundleRef.byte_length must be > 0")
        sha = self.frame_sha256.strip().lower()
        if not is_valid_sha256(sha):
            raise ValueError("ColdBundleRef.frame_sha256 must be a valid 64-char hex SHA-256")
        object.__setattr__(self, "frame_sha256", sha)


@dataclass(frozen=True, slots=True)
class ColdBundleAttachment:
    """Mapping from a live ``payload_hot_ref`` to its compacted RustFS ``ColdBundleRef``."""

    payload_hot_ref: str
    cold_ref: ColdBundleRef


@dataclass(frozen=True, slots=True)
class StreamAuditTapFrame:
    """Immutable inbound+outbound raw byte pair tapped to internal Kafka on the streaming hot path."""

    trace_id: str
    inbound_bytes: bytes
    outbound_bytes: bytes | None = None
    transform_meta: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def __post_init__(self) -> None:
        if not self.trace_id.strip():
            raise ValueError("StreamAuditTapFrame.trace_id must be non-empty")
        object.__setattr__(self, "transform_meta", MappingProxyType(dict(self.transform_meta)))


@dataclass(frozen=True, slots=True)
class ResolvedAuditPayload:
    """Resolved raw payload bytes + metadata returned to Support Inspection & Surgical Replay."""

    payload_bytes: bytes
    payload_json: JsonDict | list[object] | None
    read_source: PayloadReadSource
    transform_meta: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))


class StreamAuditTapPort(Protocol):
    """Hot-path pure-Kafka audit tap publishing raw byte pairs with <2ms latency (zero RustFS)."""

    async def publish_tap_batch(
        self, frames: Sequence[StreamAuditTapFrame]
    ) -> Result[tuple[HotAuditRef, ...], DomainError]: ...


class ColdBundleBackfillPort(Protocol):
    """Bulk SQL updater attaching compacted RustFS byte-range refs onto pending audit/delivery rows."""

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]: ...


class TieredPayloadReaderPort(Protocol):
    """Unified payload reader resolving Inline DB, Cold .igb Byte-Range, Full Bronze, or Hot Kafka."""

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
    ) -> Result[ResolvedAuditPayload, DomainError]: ...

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
    ) -> Result[ResolvedAuditPayload, DomainError]: ...


__all__ = [
    "BundleCodec",
    "ColdBundleAttachment",
    "ColdBundleBackfillPort",
    "ColdBundleRef",
    "HotAuditRef",
    "PayloadReadSource",
    "ResolvedAuditPayload",
    "StreamAuditTapFrame",
    "StreamAuditTapPort",
    "TieredPayloadReaderPort",
    "format_hot_audit_ref",
    "parse_hot_audit_ref",
]
