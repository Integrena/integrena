"""Per-record compressed ``.igb`` v1 archive bundle encoder & O(1) random-access frame decoder."""

from __future__ import annotations

import base64
import hashlib
import json
import zlib
from collections.abc import Sequence
from dataclasses import dataclass

from audit.stream_archive.ports import BundleCodec, StreamAuditTapFrame
from seedwork import (
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    ValidationError,
    canonical_json_bytes,
)

BUNDLE_FORMAT_VERSION = 1
MAX_FRAME_DECOMPRESSED_BYTES = 16 * 1024 * 1024  # 16 MiB ceiling per single audit frame
MAX_DECOMPRESSION_RATIO = 100.0
_RATIO_GUARD_MIN_OUTPUT_BYTES = 1024 * 1024


@dataclass(frozen=True, slots=True)
class EncodedBundleEntry:
    """Byte-range metadata for one frame packed inside a single ``.igb`` bundle object."""

    trace_id: str
    byte_offset: int
    byte_length: int
    codec: BundleCodec
    frame_sha256: str


@dataclass(frozen=True, slots=True)
class PackedAuditBundle:
    """Concatenated ``.igb`` binary payload and per-record O(1) byte-range index."""

    bundle_bytes: bytes
    entries: tuple[EncodedBundleEntry, ...]


def serialize_tap_frame_json(frame: StreamAuditTapFrame) -> bytes:
    """Encode a ``StreamAuditTapFrame`` as compact UTF-8 JSON bytes for Kafka tap or bundle."""
    payload: JsonDict = {
        "v": BUNDLE_FORMAT_VERSION,
        "trace_id": frame.trace_id,
        "inbound_b64": base64.b64encode(frame.inbound_bytes).decode("ascii"),
        "outbound_b64": (
            base64.b64encode(frame.outbound_bytes).decode("ascii")
            if frame.outbound_bytes is not None
            else None
        ),
        "transform_meta": dict(frame.transform_meta),
    }
    return canonical_json_bytes(payload)


def deserialize_tap_frame_json(raw_json_bytes: bytes) -> Result[StreamAuditTapFrame, DomainError]:
    """Decode compact UTF-8 JSON frame bytes back into a validated ``StreamAuditTapFrame``."""
    try:
        obj = json.loads(raw_json_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Result.fail(
            ValidationError(
                code="CORRUPT_AUDIT_FRAME_JSON",
                message=f"Audit frame JSON could not be decoded: {exc}",
                remediation_hint="Verify archive frame integrity or inspect raw object storage slice.",
            )
        )
    if not isinstance(obj, dict) or obj.get("v") != BUNDLE_FORMAT_VERSION:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_AUDIT_FRAME_VERSION",
                message="Unsupported or malformed audit bundle frame envelope.",
                remediation_hint="Expected v1 Integrena audit bundle frame.",
            )
        )
    trace_id = obj.get("trace_id")
    inbound_b64 = obj.get("inbound_b64")
    outbound_b64 = obj.get("outbound_b64")
    meta_raw = obj.get("transform_meta")
    if not isinstance(trace_id, str) or not trace_id.strip() or not isinstance(inbound_b64, str):
        return Result.fail(
            ValidationError(
                code="INVALID_AUDIT_FRAME_FIELDS",
                message="Audit frame missing required trace_id or inbound_b64.",
                remediation_hint="Inspect the producer writing to integrena.audit.payloads.",
            )
        )
    try:
        inbound_bytes = base64.b64decode(inbound_b64, validate=True)
        outbound_bytes = (
            base64.b64decode(outbound_b64, validate=True) if isinstance(outbound_b64, str) else None
        )
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="CORRUPT_AUDIT_FRAME_BASE64",
                message=f"Audit frame base64 payload is corrupt: {exc}",
                remediation_hint="Inspect raw archive bytes or re-archive from source Kafka topic.",
            )
        )
    clean_meta: dict[str, str] = {}
    if isinstance(meta_raw, dict):
        for k, v in meta_raw.items():
            if isinstance(k, str) and isinstance(v, str):
                clean_meta[k] = v
    return Result.ok(
        StreamAuditTapFrame(
            trace_id=trace_id,
            inbound_bytes=inbound_bytes,
            outbound_bytes=outbound_bytes,
            transform_meta=clean_meta,
        )
    )


def pack_audit_bundle(
    frames: Sequence[StreamAuditTapFrame],
    *,
    codec: BundleCodec = BundleCodec.ZLIB,
) -> PackedAuditBundle:
    """Pack frames into one contiguous ``.igb`` buffer with independent per-frame compression."""
    buf = bytearray()
    entries: list[EncodedBundleEntry] = []
    for frame in frames:
        raw_json = serialize_tap_frame_json(frame)
        encoded = zlib.compress(raw_json, level=6) if codec is BundleCodec.ZLIB else raw_json
        offset = len(buf)
        buf.extend(encoded)
        entries.append(
            EncodedBundleEntry(
                trace_id=frame.trace_id,
                byte_offset=offset,
                byte_length=len(encoded),
                codec=codec,
                frame_sha256=hashlib.sha256(encoded).hexdigest(),
            )
        )
    return PackedAuditBundle(bundle_bytes=bytes(buf), entries=tuple(entries))


def decode_bundle_slice(
    slice_bytes: bytes,
    *,
    codec: BundleCodec,
    expected_sha256: str | None = None,
    max_decompressed_bytes: int = MAX_FRAME_DECOMPRESSED_BYTES,
) -> Result[StreamAuditTapFrame, DomainError]:
    """Verify SHA-256, decompress one ``.igb`` slice with zip-bomb guards, and decode frame."""
    if expected_sha256 is not None:
        actual_sha = hashlib.sha256(slice_bytes).hexdigest()
        if actual_sha != expected_sha256.strip().lower():
            return Result.fail(
                ValidationError(
                    code="AUDIT_FRAME_SHA256_MISMATCH",
                    message=(
                        f"Archive slice SHA-256 mismatch (expected {expected_sha256}, "
                        f"got {actual_sha})."
                    ),
                    remediation_hint="Archive slice may be corrupted or byte-range offset mismatched.",
                )
            )
    if codec is BundleCodec.NONE:
        if len(slice_bytes) > max_decompressed_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="AUDIT_FRAME_TOO_LARGE",
                    message=f"Audit frame exceeds maximum size ({max_decompressed_bytes} bytes).",
                    remediation_hint="Stream large payloads via Bronze object storage instead of inline frames.",
                )
            )
        return deserialize_tap_frame_json(slice_bytes)

    try:
        decomp = zlib.decompressobj()
        decompressed = decomp.decompress(slice_bytes, max_decompressed_bytes + 1)
        if len(decompressed) > max_decompressed_bytes or decomp.unconsumed_tail:
            return Result.fail(
                PayloadTooLargeError(
                    code="AUDIT_FRAME_DECOMPRESSION_LIMIT",
                    message=(
                        f"Decompressed audit frame exceeded safety limit "
                        f"({max_decompressed_bytes} bytes)."
                    ),
                    remediation_hint="Decompression bomb guard blocked oversized archive frame.",
                )
            )
        tail = decomp.flush(max(1, max_decompressed_bytes - len(decompressed) + 1))
        full = decompressed + tail
        if len(full) > max_decompressed_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="AUDIT_FRAME_DECOMPRESSION_LIMIT",
                    message=(
                        f"Decompressed audit frame exceeded safety limit "
                        f"({max_decompressed_bytes} bytes)."
                    ),
                    remediation_hint="Decompression bomb guard blocked oversized archive frame.",
                )
            )
        if (
            len(full) >= _RATIO_GUARD_MIN_OUTPUT_BYTES
            and slice_bytes
            and (len(full) / len(slice_bytes)) > MAX_DECOMPRESSION_RATIO
        ):
            return Result.fail(
                PayloadTooLargeError(
                    code="AUDIT_FRAME_RATIO_EXCEEDED",
                    message="Archive frame exceeded maximum safe compression ratio.",
                    remediation_hint="Inspect archive bundle for suspicious compression ratio.",
                )
            )
    except zlib.error as exc:
        return Result.fail(
            ValidationError(
                code="AUDIT_FRAME_DECOMPRESS_FAILED",
                message=f"Failed to decompress archive frame: {exc}",
                remediation_hint="Verify archive bundle codec and byte-range offset/length.",
            )
        )
    return deserialize_tap_frame_json(full)


__all__ = [
    "BUNDLE_FORMAT_VERSION",
    "MAX_DECOMPRESSION_RATIO",
    "MAX_FRAME_DECOMPRESSED_BYTES",
    "EncodedBundleEntry",
    "PackedAuditBundle",
    "decode_bundle_slice",
    "deserialize_tap_frame_json",
    "pack_audit_bundle",
    "serialize_tap_frame_json",
]
