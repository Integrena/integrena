"""Transport-agnostic Claim-Check payload hydration for Platform Ingress."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import datetime

from audit import RawEventAuditRepositoryPort
from connections import ConnectionRepositoryPort
from ingress.contracts import (
    InboundClaimCheckInput,
    InboundMessage,
    InboundTransport,
    IngressErrorCode,
)
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError, utc_now
from storage.ports import ObjectStoragePort


async def hydrate_inbound_message(
    claim: InboundClaimCheckInput,
    *,
    event_type: str,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    connection_repo: ConnectionRepositoryPort | None,
    clock: Callable[[], datetime] = utc_now,
) -> Result[InboundMessage, DomainError]:
    """Hydrate a Claim-Check reference into a normalized JSON InboundMessage."""
    source_system = (claim.source_system or "").strip().lower() or None
    bronze_uri = claim.bronze_uri
    parsed_json: JsonValue | None = None
    payload_sha256 = ""
    payload_bytes = 0
    received_at_utc = clock()

    if source_system is None and claim.connection_id and connection_repo is not None:
        conn = await connection_repo.get_by_id(claim.connection_id)
        if conn is not None and conn.vendor.strip():
            source_system = conn.vendor.strip().lower()

    if raw_event_repo is not None and claim.raw_event_id:
        raw = await raw_event_repo.get_by_id(claim.raw_event_id)
        if raw is not None:
            if source_system is None and raw.source_system.strip():
                source_system = raw.source_system.strip().lower()
            if bronze_uri is None:
                bronze_uri = raw.bronze_uri
            if raw.request_payload_json is not None:
                parsed_json = raw.request_payload_json
            payload_sha256 = raw.payload_sha256
            payload_bytes = raw.payload_bytes
            received_at_utc = raw.received_at_utc

    raw_bytes: bytes | None = None
    if parsed_json is None and bronze_uri is not None and object_storage is not None:
        bytes_res = await object_storage.get_bytes(bronze_uri)
        if bytes_res.is_err:
            return Result.fail(bytes_res.unwrap_err())
        raw_bytes = bytes_res.unwrap()
        try:
            parsed_json = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code=IngressErrorCode.INVALID_PAYLOAD.value,
                    message=f"Inbound Bronze payload is not valid UTF-8 JSON: {exc}",
                    remediation_hint="Inspect the archived raw Bronze object for malformed JSON.",
                )
            )

    if not isinstance(parsed_json, dict):
        return Result.fail(
            ValidationError(
                code=IngressErrorCode.INVALID_PAYLOAD.value,
                message="Inbound payload must be a JSON object.",
                remediation_hint="Verify the sender transmits a valid UTF-8 JSON object.",
            )
        )

    payload_dict: JsonDict = {str(k): v for k, v in parsed_json.items()}
    if not payload_sha256 or payload_bytes <= 0:
        encoded = (
            raw_bytes
            if raw_bytes is not None
            else json.dumps(payload_dict, separators=(",", ":"), sort_keys=True).encode("utf-8")
        )
        payload_sha256 = payload_sha256 or hashlib.sha256(encoded).hexdigest()
        payload_bytes = payload_bytes or len(encoded)

    try:
        transport = InboundTransport(claim.transport.strip().upper())
    except ValueError:
        transport = InboundTransport.WEBHOOK

    return Result.ok(
        InboundMessage(
            trace_id=claim.trace_id,
            transport=transport,
            source_system=source_system or claim.endpoint_slug or "external",
            payload=payload_dict,
            payload_sha256=payload_sha256,
            payload_bytes=payload_bytes,
            received_at_utc=received_at_utc,
            handler_key=claim.handler_key,
            event_type=event_type,
            external_correlation_id=claim.correlation_id,
            connection_id=claim.connection_id,
            raw_event_id=claim.raw_event_id,
            bronze_uri=bronze_uri,
            replay_id=claim.replay_id,
        )
    )


__all__ = ["hydrate_inbound_message"]
