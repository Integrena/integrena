"""Oracle MDM Silver batch ingest endpoint with inline & Claim-Check verification."""

from __future__ import annotations

import base64
import binascii
import hashlib
from collections.abc import Callable
from datetime import UTC, datetime

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.domain.ports import CorrelationLane
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.common.http_parsing import (
    IDEMPOTENCY_KEY_HEADER,
    evaluate_rest_chaos_response,
    parse_json_object,
    parse_non_negative_int,
)
from gridtwin.systems.mdm.oracle.state import (
    MdmBatchReceiptRecord,
    OracleMdmSimulatorState,
    validate_claim_check_uri,
    verify_claim_check_object,
)
from storage import ClaimCheckMode
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


def attach_mdm_batch_route(
    app: FastAPI,
    *,
    state: OracleMdmSimulatorState,
    claim_storage: ObjectStoragePort | None,
    correlation_tracker: CorrelationTracker | None,
    resolved_clock: Callable[[], datetime],
) -> None:
    """Attach POST /mdm/v1/batches Silver batch receiver route."""

    @app.post("/mdm/v1/batches")
    async def receive_mdm_batch(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="oracle_mdm".upper())
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        count_res = parse_non_negative_int(
            body.get("recordCount"), field_name="recordCount", default=0
        )
        if count_res.is_err:
            return count_res.unwrap_err()

        raw_mode = body.get("deliveryMode", ClaimCheckMode.INLINE.value)
        if not isinstance(raw_mode, str) or raw_mode not in (
            ClaimCheckMode.INLINE.value,
            ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value,
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_DELIVERY_MODE",
                    "message": f"Unsupported deliveryMode: {raw_mode!r}.",
                },
            )
        delivery_mode = raw_mode

        raw_batch_id = body.get("batchId")
        if raw_batch_id is not None and not isinstance(raw_batch_id, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_BATCH_ID",
                    "message": "Field 'batchId' must be a string.",
                },
            )
        batch_id = raw_batch_id.strip() if isinstance(raw_batch_id, str) else ""

        raw_sha = body.get("payloadSha256")
        if raw_sha is not None and not isinstance(raw_sha, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_PAYLOAD_SHA256",
                    "message": "Field 'payloadSha256' must be a string.",
                },
            )
        expected_sha = raw_sha.strip().lower() if isinstance(raw_sha, str) else ""

        claim_uri_raw = body.get("claimCheckUri")
        if claim_uri_raw is not None and not isinstance(claim_uri_raw, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Field 'claimCheckUri' must be a string.",
                },
            )
        claim_uri = (
            claim_uri_raw.strip()
            if isinstance(claim_uri_raw, str) and claim_uri_raw.strip()
            else None
        )
        claim_verified = False

        if delivery_mode == ClaimCheckMode.INLINE.value and "payloadText" in body:
            raw_text = body["payloadText"]
            if not isinstance(raw_text, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_PAYLOAD_TEXT",
                        "message": "Field 'payloadText' must be a string.",
                    },
                )
            raw_enc = body.get("payloadEncoding", "utf-8")
            encoding = raw_enc.strip().lower() if isinstance(raw_enc, str) else ""
            if encoding not in ("utf-8", "base64"):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_INLINE_PAYLOAD_ENCODING",
                        "message": f"Unsupported payloadEncoding: {raw_enc!r}.",
                    },
                )
            try:
                decoded_bytes = (
                    base64.b64decode(raw_text.encode("ascii"), validate=True)
                    if encoding == "base64"
                    else raw_text.encode("utf-8")
                )
            except (binascii.Error, UnicodeEncodeError, ValueError):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_INLINE_PAYLOAD_ENCODING",
                        "message": "Invalid base64 payloadText.",
                    },
                )
            actual_sha = hashlib.sha256(decoded_bytes).hexdigest()
            if expected_sha and actual_sha != expected_sha:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "MDM_SHA256_MISMATCH",
                        "expected": expected_sha,
                        "actual": actual_sha,
                    },
                )
        elif delivery_mode == ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value:
            if claim_uri is None:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "MDM_MISSING_CLAIM_CHECK_URI",
                        "message": (
                            "OBJECT_STORAGE_CLAIM_CHECK delivery requires a non-empty claimCheckUri."
                        ),
                    },
                )
            uri_check = validate_claim_check_uri(claim_uri)
            if uri_check.is_err:
                return uri_check.unwrap_err()
            if claim_storage is not None:
                verify_res = await verify_claim_check_object(
                    storage=claim_storage,
                    claim_check_uri=claim_uri,
                    expected_sha256=expected_sha,
                )
                if verify_res.is_err:
                    return verify_res.unwrap_err()
                claim_verified = True

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key, prefix="mdm-ack"
        )
        corr_id = (
            request.headers.get("x-correlation-id", "").strip()
            or str(body.get("correlationId") or "").strip()
            or batch_id
        )
        trace_id = request.headers.get("x-trace-id", "").strip() or None
        now_utc = resolved_clock().astimezone(UTC)
        if reservation.is_duplicate:
            if correlation_tracker is not None:
                correlation_tracker.record_received(
                    corr_id,
                    component_id="mdm_oracle",
                    lane=CorrelationLane.MDM_BATCH,
                    recorded_at_utc=now_utc,
                    trace_id=trace_id,
                    idempotency_key=idempotency_key,
                    is_duplicate=True,
                )
            return JSONResponse(
                status_code=200,
                content={"ackId": reservation.ack_id, "duplicate": True},
            )

        try:
            record = MdmBatchReceiptRecord(
                ack_id=reservation.ack_id,
                idempotency_key=idempotency_key,
                batch_id=batch_id,
                delivery_mode=delivery_mode,
                record_count=count_res.unwrap(),
                payload_sha256=expected_sha,
                claim_check_uri=claim_uri,
                claim_check_verified=claim_verified,
            )
            state.mdm_batches.append(record)
            if correlation_tracker is not None:
                correlation_tracker.record_received(
                    corr_id,
                    component_id="mdm_oracle",
                    lane=CorrelationLane.MDM_BATCH,
                    recorded_at_utc=now_utc,
                    trace_id=trace_id,
                    idempotency_key=idempotency_key,
                    is_duplicate=False,
                )
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        logger.info(
            "mdm_oracle_sim_batch_received",
            ack_id=reservation.ack_id,
            batch_id=record.batch_id,
            delivery_mode=delivery_mode,
            record_count=record.record_count,
            claim_check_verified=claim_verified,
        )
        return JSONResponse(
            status_code=202,
            content={"ackId": reservation.ack_id, "status": "ACCEPTED"},
        )
