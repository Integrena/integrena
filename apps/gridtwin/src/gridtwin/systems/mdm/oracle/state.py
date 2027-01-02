"""State models and claim-check verification for the Oracle Utilities MDM simulator."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime
from urllib.parse import unquote, urlparse

from fastapi.responses import JSONResponse

from gridtwin.chaos import ChaosEngine
from gridtwin.systems.common.discovery_routes import BoundedRingBuffer
from gridtwin.systems.common.http_parsing import IdempotencyTracker
from seedwork import JsonDict, Result
from storage.codecs import StorageCodec
from storage.ports import ObjectStoragePort

_ALLOWED_CLAIM_URI_SCHEMES: frozenset[str] = frozenset(
    {"", "memory", "s3", "gs", "az", "abfs", "file"}
)
_SHA256_HEX_RE = re.compile(r"\A[0-9a-f]{64}\Z")


@dataclass(frozen=True)
class MdmBatchReceiptRecord:
    """Recorded Oracle MDM Silver batch receipt."""

    ack_id: str
    idempotency_key: str
    batch_id: str
    delivery_mode: str
    record_count: int
    payload_sha256: str
    claim_check_uri: str | None
    claim_check_verified: bool = False


@dataclass(frozen=True)
class MdmCommandCallbackRecord:
    """Recorded UC-02 remote command callback received by the Oracle MDM simulator."""

    ack_id: str
    idempotency_key: str
    event_kind: str
    batch_id: str
    external_batch_id: str
    status: str
    command_count: int
    correlation_id: str
    payload: JsonDict
    received_at_utc: datetime


@dataclass
class OracleMdmSimulatorState:
    """Inspectable per-instance state for Oracle MDM simulator."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    mdm_batches: BoundedRingBuffer[MdmBatchReceiptRecord] = field(default_factory=BoundedRingBuffer)
    recorded_command_callbacks: BoundedRingBuffer[MdmCommandCallbackRecord] = field(
        default_factory=BoundedRingBuffer
    )

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def validate_claim_check_uri(uri: str) -> Result[str, JSONResponse]:
    cleaned = uri.strip()
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "claimCheckUri contains forbidden characters.",
                },
            )
        )
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in _ALLOWED_CLAIM_URI_SCHEMES:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": f"Unsupported claimCheckUri scheme '{parsed.scheme}'.",
                },
            )
        )
    decoded_path = unquote(parsed.path)
    if "\x00" in decoded_path or "\\" in decoded_path:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Decoded claimCheckUri contains forbidden characters.",
                },
            )
        )
    if not parsed.scheme and decoded_path.startswith("/"):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Relative claimCheckUri must not start with '/'.",
                },
            )
        )
    segments = [seg for seg in decoded_path.split("/") if seg]
    if not segments or any(seg in (".", "..") for seg in segments):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "PATH_TRAVERSAL_BLOCKED",
                    "message": "claimCheckUri contains forbidden path traversal segments.",
                },
            )
        )
    return Result.ok(cleaned)


async def verify_claim_check_object(
    *,
    storage: ObjectStoragePort,
    claim_check_uri: str,
    expected_sha256: str,
) -> Result[None, JSONResponse]:
    uri_res = validate_claim_check_uri(claim_check_uri)
    if uri_res.is_err:
        return Result.fail(uri_res.unwrap_err())
    valid_uri = uri_res.unwrap()
    if not _SHA256_HEX_RE.fullmatch(expected_sha256):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_PAYLOAD_SHA256",
                    "message": (
                        "OBJECT_STORAGE_CLAIM_CHECK requires a valid 64-char hex payloadSha256."
                    ),
                },
            )
        )
    read_res = await storage.get_bytes(valid_uri)
    if read_res.is_err:
        err = read_res.unwrap_err()
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": f"Failed to read claimCheckUri '{claim_check_uri}': {err.message}",
                },
            )
        )
    codec = StorageCodec.detect_from_uri(urlparse(valid_uri).path)
    decomp_res = StorageCodec.decompress(read_res.unwrap(), codec)
    if decomp_res.is_err:
        err = decomp_res.unwrap_err()
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": (
                        f"Failed to decompress claimCheckUri '{claim_check_uri}': {err.message}"
                    ),
                },
            )
        )
    actual_sha = hashlib.sha256(decomp_res.unwrap()).hexdigest()
    if actual_sha != expected_sha256:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": (
                        "Decompressed claim-check payload SHA-256 does not match payloadSha256."
                    ),
                    "expected": expected_sha256,
                    "actual": actual_sha,
                },
            )
        )
    return Result.ok(None)
