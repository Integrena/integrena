"""Oracle MDM command callback, stats, and canonical entity CRUD routes."""

from __future__ import annotations

from datetime import UTC, datetime

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.systems.common.entity_crud_routes import mount_entity_crud_routes
from gridtwin.systems.common.http_parsing import (
    IDEMPOTENCY_KEY_HEADER,
    evaluate_rest_chaos_response,
    parse_json_object,
)
from gridtwin.systems.mdm.oracle.state import (
    MdmCommandCallbackRecord,
    OracleMdmSimulatorState,
)

logger = structlog.get_logger(__name__)


def attach_mdm_command_and_crud_routes(
    app: FastAPI,
    *,
    state: OracleMdmSimulatorState,
) -> None:
    """Attach command callback, stats, and entity sync CRUD routes to Oracle MDM app."""

    @app.post("/command-callbacks")
    async def receive_command_callback(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
        x_correlation_id: str = Header(default="", alias="X-Correlation-Id"),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="oracle_mdm".upper())
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        raw_event_kind = body.get("event_kind")
        if not isinstance(raw_event_kind, str) or not raw_event_kind.strip():
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_EVENT_KIND",
                    "message": "Field 'event_kind' is required.",
                },
            )
        event_kind = raw_event_kind.strip()
        for field_name in ("batch_id", "external_batch_id", "status", "correlation_id"):
            field_val = body.get(field_name)
            if field_val is not None and not isinstance(field_val, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_CALLBACK_FIELD",
                        "message": f"Field '{field_name}' must be a string when provided.",
                    },
                )
        raw_commands = body.get("commands")
        if raw_commands is not None and not isinstance(raw_commands, list):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CALLBACK_FIELD",
                    "message": "Field 'commands' must be a list when provided.",
                },
            )
        raw_batch_id = body.get("batch_id")
        batch_id = raw_batch_id.strip() if isinstance(raw_batch_id, str) else ""
        raw_ext_batch = body.get("external_batch_id")
        external_batch_id = raw_ext_batch.strip() if isinstance(raw_ext_batch, str) else ""
        raw_status = body.get("status")
        status_str = raw_status.strip() if isinstance(raw_status, str) else ""
        command_count = len(raw_commands) if isinstance(raw_commands, list) else 0
        raw_corr = body.get("correlation_id")
        corr_id = (
            raw_corr.strip()
            if isinstance(raw_corr, str) and raw_corr.strip()
            else x_correlation_id.strip()
        )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key, prefix="mdm-cb"
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={
                    "ackId": reservation.ack_id,
                    "status": "RECEIVED",
                    "event_kind": event_kind,
                    "duplicate": True,
                },
            )

        try:
            state.recorded_command_callbacks.append(
                MdmCommandCallbackRecord(
                    ack_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    event_kind=event_kind,
                    batch_id=batch_id,
                    external_batch_id=external_batch_id,
                    status=status_str,
                    command_count=command_count,
                    correlation_id=corr_id,
                    payload=body,
                    received_at_utc=datetime.now(UTC),
                )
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
            "mdm_oracle_sim_command_callback_received",
            ack_id=reservation.ack_id,
            batch_id=batch_id,
            event_kind=event_kind,
            command_count=command_count,
        )
        return JSONResponse(
            status_code=200,
            content={"ackId": reservation.ack_id, "status": "RECEIVED", "event_kind": event_kind},
        )

    @app.get("/twin/command-callbacks")
    async def list_command_callbacks() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "count": state.recorded_command_callbacks.total_count,
                "callbacks": [
                    {
                        "ack_id": rec.ack_id,
                        "event_kind": rec.event_kind,
                        "batch_id": rec.batch_id,
                        "external_batch_id": rec.external_batch_id,
                        "status": rec.status,
                        "command_count": rec.command_count,
                        "correlation_id": rec.correlation_id,
                        "received_at_utc": rec.received_at_utc.isoformat(),
                    }
                    for rec in state.recorded_command_callbacks.snapshot()
                ],
            },
        )

    @app.get("/twin/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "mdm_oracle",
                "batches": state.mdm_batches.total_count,
                "command_callbacks": state.recorded_command_callbacks.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    for attr, path, prefix in (
        ("consumer_crud_store", "/api/v1/accounts", "MDM-ACC"),
        ("meter_crud_store", "/api/v1/meters", "MDM-MTR"),
        ("service_order_crud_store", "/api/v1/service-orders", "MDM-SO"),
        ("premise_crud_store", "/api/v1/premises", "MDM-PRM"),
        ("service_point_crud_store", "/api/v1/service-points", "MDM-SP"),
        ("grid_topology_crud_store", "/api/v1/grid-topology", "MDM-TOPO"),
    ):
        setattr(
            app.state,
            attr,
            mount_entity_crud_routes(app, app_slug="oracle_mdm", base_path=path, id_prefix=prefix),
        )
