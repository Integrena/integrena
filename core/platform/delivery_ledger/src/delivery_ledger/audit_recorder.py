"""Generic outbound REST/transport delivery audit helpers for Two-Phase DeliveryLedger."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime
from typing import Protocol, runtime_checkable

import structlog

from delivery_ledger.domain import DeliveryLedgerEntry, DeliveryTransport
from delivery_ledger.ports import DeliveryLedgerRepositoryPort
from security import scrub_string_value
from seedwork import DomainError, JsonDict

logger = structlog.get_logger(__name__)


@runtime_checkable
class _HasHttpStatusCode(Protocol):
    @property
    def status_code(self) -> int: ...


def _extract_http_status_code(err: DomainError) -> int | None:
    if isinstance(err, _HasHttpStatusCode):
        raw: object = err.status_code
    elif isinstance(err.details, Mapping):
        raw = err.details.get("status_code")
    else:
        return None
    return raw if isinstance(raw, int) and not isinstance(raw, bool) else None


async def record_outbound_delivered(
    *,
    repo: DeliveryLedgerRepositoryPort | None,
    idempotency_key: str,
    target_system: str,
    entity_type: str,
    entity_id: str,
    trace_id: str | None,
    correlation_id: str | None,
    http_status_code: int,
    external_ack_id: str | None,
    request_payload_json: JsonDict,
    response_payload_json: JsonDict | None,
    outbound_payload_uri: str | None,
    now_utc: datetime,
    transport: DeliveryTransport = DeliveryTransport.REST,
    contains_pii: bool = False,
    record_count: int = 1,
) -> None:
    """Persist a direct outbound request + response into DeliveryLedger for Support visibility."""
    if repo is None:
        return
    req_bytes = json.dumps(request_payload_json, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    entry_res = DeliveryLedgerEntry.delivered_direct(
        idempotency_key=idempotency_key,
        target_system=target_system,
        transport=transport,
        payload_sha256=hashlib.sha256(req_bytes).hexdigest(),
        record_count=record_count,
        delivered_at_utc=now_utc,
        entity_type=entity_type,
        entity_id=entity_id,
        contains_pii=contains_pii,
        trace_id=trace_id,
        correlation_id=correlation_id,
        http_status_code=http_status_code,
        external_ack_id=external_ack_id,
        request_payload_json=request_payload_json,
        response_payload_json=response_payload_json,
        outbound_payload_uri=outbound_payload_uri,
    )
    if entry_res.is_err:
        logger.error(
            "outbound_delivery_audit_invalid",
            entity_id=entity_id,
            error_code=entry_res.unwrap_err().code,
        )
        return
    save_res = await repo.record_delivered_batch((entry_res.unwrap(),))
    if save_res.is_err:
        logger.error(
            "outbound_delivery_audit_save_failed",
            entity_id=entity_id,
            error_code=save_res.unwrap_err().code,
        )


async def record_outbound_failed(
    *,
    repo: DeliveryLedgerRepositoryPort | None,
    idempotency_key: str,
    target_system: str,
    entity_type: str,
    entity_id: str,
    trace_id: str | None,
    correlation_id: str | None,
    request_payload_json: JsonDict,
    err: DomainError,
    now_utc: datetime,
    transport: DeliveryTransport = DeliveryTransport.REST,
    contains_pii: bool = False,
    record_count: int = 1,
) -> None:
    """Persist a failed outbound attempt (4xx/5xx/timeout) into DeliveryLedger for Support."""
    if repo is None:
        return
    req_bytes = json.dumps(request_payload_json, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    http_status = _extract_http_status_code(err)
    safe_msg = scrub_string_value(err.message)
    resp_json: JsonDict = {"errorCode": err.code, "message": safe_msg}
    if http_status is not None:
        resp_json["httpStatusCode"] = http_status
    in_flight_res = DeliveryLedgerEntry.in_flight(
        idempotency_key=idempotency_key,
        target_system=target_system,
        transport=transport,
        payload_sha256=hashlib.sha256(req_bytes).hexdigest(),
        record_count=record_count,
        created_at_utc=now_utc,
        entity_type=entity_type,
        entity_id=entity_id,
        contains_pii=contains_pii,
        trace_id=trace_id,
        correlation_id=correlation_id,
        request_payload_json=request_payload_json,
    )
    if in_flight_res.is_err:
        return
    claim_res = await repo.claim_in_flight(in_flight_res.unwrap(), now_utc=now_utc)
    if claim_res.is_err:
        return
    failed_res = claim_res.unwrap().entry.mark_failed(
        error_code=err.code,
        error_detail=safe_msg,
        http_status_code=http_status,
        response_payload_json=resp_json,
        failed_at_utc=now_utc,
    )
    if failed_res.is_err:
        return
    await repo.update_final(failed_res.unwrap())


__all__ = ["record_outbound_delivered", "record_outbound_failed"]
