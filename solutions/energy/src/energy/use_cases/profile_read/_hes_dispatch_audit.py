"""Outbound HES command dispatch audit recorder (202 Async ACK, 200 Sync, and 4xx/5xx failures)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Protocol, runtime_checkable

import structlog

from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from energy.domain.models import EnergyEntity, ProfileReadBatch, ProfileReadCommand
from runtime.worker import RuntimeContext
from security import scrub_string_value
from seedwork import DomainError, JsonDict

logger = structlog.get_logger(__name__)


@runtime_checkable
class _HasHttpStatusCode(Protocol):
    @property
    def status_code(self) -> int: ...


def _extract_http_status_code(err: DomainError) -> int | None:
    if isinstance(err, _HasHttpStatusCode):
        raw_status: object = err.status_code
    elif isinstance(err.details, Mapping):
        raw_status = err.details.get("status_code")
    else:
        return None
    return raw_status if isinstance(raw_status, int) and not isinstance(raw_status, bool) else None


def build_fallback_hes_request_payload(
    *,
    endpoint_url: str,
    hes_device_id: str,
    profile_obis_canonical: str,
    batch: ProfileReadBatch,
) -> JsonDict:
    """Build sanitized outbound HES request audit JSON (never includes auth headers)."""
    body: JsonDict = {
        "deviceId": hes_device_id,
        "profileObis": profile_obis_canonical,
    }
    if batch.start_date_utc is not None:
        body["fromUtc"] = batch.start_date_utc.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if batch.end_date_utc is not None:
        body["toUtc"] = batch.end_date_utc.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return {"method": "POST", "endpointUrl": endpoint_url, "body": body}


async def record_hes_dispatch_delivered(
    *,
    ctx: RuntimeContext,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    attempt_num: int,
    vendor: str,
    http_status_code: int,
    external_ack_id: str | None,
    request_payload_json: JsonDict,
    response_payload_json: JsonDict | None,
    bronze_uri: str | None,
    now_utc: datetime,
) -> None:
    """Persist outbound HES REST request + 202/200 response in delivery_ledger for Support."""
    if ctx.delivery_ledger_repo is None:
        return
    req_bytes = json.dumps(request_payload_json, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    entry_res = DeliveryLedgerEntry.delivered_direct(
        idempotency_key=f"pr:{batch.id}:{command.tracking_id}:hes-dispatch:a{attempt_num}",
        target_system=vendor,
        transport=DeliveryTransport.REST,
        payload_sha256=hashlib.sha256(req_bytes).hexdigest(),
        record_count=1,
        delivered_at_utc=now_utc,
        entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
        entity_id=command.id,
        contains_pii=False,
        trace_id=batch.trace_id,
        correlation_id=batch.request_id,
        http_status_code=http_status_code,
        external_ack_id=external_ack_id,
        request_payload_json=request_payload_json,
        response_payload_json=response_payload_json,
        outbound_payload_uri=bronze_uri,
    )
    if entry_res.is_err:
        logger.error(
            "profile_read_hes_dispatch_audit_invalid",
            batch_id=batch.id,
            command_id=command.id,
            error_code=entry_res.unwrap_err().code,
        )
        return
    save_res = await ctx.delivery_ledger_repo.record_delivered_batch((entry_res.unwrap(),))
    if save_res.is_err:
        logger.error(
            "profile_read_hes_dispatch_audit_save_failed",
            batch_id=batch.id,
            command_id=command.id,
            error_code=save_res.unwrap_err().code,
        )


async def record_hes_dispatch_failed(
    *,
    ctx: RuntimeContext,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    attempt_num: int,
    vendor: str,
    request_payload_json: JsonDict,
    err: DomainError,
    now_utc: datetime,
) -> None:
    """Persist failed outbound HES REST attempt (4xx/5xx/timeout) in delivery_ledger for Support."""
    if ctx.delivery_ledger_repo is None:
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
        idempotency_key=f"pr:{batch.id}:{command.tracking_id}:hes-dispatch:a{attempt_num}",
        target_system=vendor,
        transport=DeliveryTransport.REST,
        payload_sha256=hashlib.sha256(req_bytes).hexdigest(),
        record_count=1,
        created_at_utc=now_utc,
        entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
        entity_id=command.id,
        contains_pii=False,
        trace_id=batch.trace_id,
        correlation_id=batch.request_id,
        request_payload_json=request_payload_json,
    )
    if in_flight_res.is_err:
        logger.error(
            "profile_read_hes_dispatch_failed_audit_invalid",
            batch_id=batch.id,
            command_id=command.id,
            error_code=in_flight_res.unwrap_err().code,
        )
        return
    claim_res = await ctx.delivery_ledger_repo.claim_in_flight(
        in_flight_res.unwrap(), now_utc=now_utc
    )
    if claim_res.is_err:
        logger.error(
            "profile_read_hes_dispatch_failed_audit_claim_failed",
            batch_id=batch.id,
            command_id=command.id,
            error_code=claim_res.unwrap_err().code,
        )
        return
    claimed = claim_res.unwrap().entry
    failed_res = claimed.mark_failed(
        error_code=err.code,
        error_detail=safe_msg,
        http_status_code=http_status,
        response_payload_json=resp_json,
        failed_at_utc=now_utc,
    )
    if failed_res.is_err:
        logger.error(
            "profile_read_hes_dispatch_failed_audit_transition_invalid",
            batch_id=batch.id,
            command_id=command.id,
            error_code=failed_res.unwrap_err().code,
        )
        return
    upd_res = await ctx.delivery_ledger_repo.update_final(failed_res.unwrap())
    if upd_res.is_err:
        logger.error(
            "profile_read_hes_dispatch_failed_audit_update_failed",
            batch_id=batch.id,
            command_id=command.id,
            error_code=upd_res.unwrap_err().code,
        )


__all__ = [
    "build_fallback_hes_request_payload",
    "record_hes_dispatch_delivered",
    "record_hes_dispatch_failed",
]
