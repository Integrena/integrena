"""Validation & mutation handlers for GridTwin /twin/topology and /twin/namespaces endpoints."""

from __future__ import annotations

import math
from datetime import datetime

from fastapi.responses import JSONResponse, Response

from gridtwin.domain.assets import CommsState, MeterBreakerState
from gridtwin.domain.entities import FleetScale
from gridtwin.world import WorldRuntime, WorldRuntimeManager
from seedwork import DomainError, JsonDict, NotFoundError


def bad_request(code: str, message: str, hint: str, *, status_code: int = 400) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"error": code, "message": message, "remediation_hint": hint},
    )


def domain_error_response(err: DomainError) -> JSONResponse:
    status = 404 if isinstance(err, NotFoundError) else 400
    return bad_request(err.code, err.message, err.remediation_hint, status_code=status)


def resolve_world(
    manager: WorldRuntimeManager,
    utility_id: str,
) -> tuple[WorldRuntime | None, JSONResponse | None]:
    res = manager.get(utility_id)
    if res.is_err:
        return None, domain_error_response(res.unwrap_err())
    return res.unwrap(), None


def handle_create_namespace(manager: WorldRuntimeManager, body: JsonDict) -> Response:
    raw_id = body.get("utility_id")
    if not isinstance(raw_id, str) or not raw_id.strip():
        return bad_request(
            "INVALID_UTILITY_ID",
            "Field 'utility_id' must be a non-empty string.",
            "Pass a non-empty string like 'utility-north'.",
        )
    raw_scale = body.get("scale", FleetScale.MINI.value)
    if not isinstance(raw_scale, str):
        return bad_request(
            "INVALID_SCALE",
            "Field 'scale' must be a string.",
            "Use MINI, STANDARD, or HIGH_VOLUME.",
        )
    try:
        scale = FleetScale(raw_scale.strip().upper())
    except ValueError:
        return bad_request(
            "INVALID_SCALE",
            f"Unknown scale '{raw_scale}'.",
            "Use MINI, STANDARD, or HIGH_VOLUME.",
        )
    raw_seed = body.get("seed", 42)
    if isinstance(raw_seed, bool) or not isinstance(raw_seed, int):
        return bad_request(
            "INVALID_SEED",
            "Field 'seed' must be an integer.",
            "Provide an integer seed such as 42.",
        )
    res = manager.create_namespace(raw_id.strip(), scale=scale, seed=raw_seed)
    if res.is_err:
        return domain_error_response(res.unwrap_err())
    return JSONResponse(status_code=201, content=res.unwrap().overview_snapshot())


def handle_update_meter_state(world: WorldRuntime, meter_serial: str, body: JsonDict) -> Response:
    if world.causality.get_meter(meter_serial) is None:
        return bad_request(
            "METER_NOT_FOUND",
            f"Unknown meter_serial '{meter_serial}'.",
            "Query GET /twin/topology.",
            status_code=404,
        )

    parsed_breaker: MeterBreakerState | None = None
    if (raw_breaker := body.get("breaker_state")) is not None:
        if not isinstance(raw_breaker, str):
            return bad_request(
                "INVALID_BREAKER_STATE",
                "breaker_state must be a string.",
                "Use CLOSED, OPEN_REMOTE, or DE_ENERGIZED_FAULT.",
            )
        try:
            parsed_breaker = MeterBreakerState(raw_breaker.strip().upper())
        except ValueError:
            return bad_request(
                "INVALID_BREAKER_STATE",
                f"Unknown breaker_state '{raw_breaker}'.",
                "Use CLOSED, OPEN_REMOTE, or DE_ENERGIZED_FAULT.",
            )

    parsed_comms: CommsState | None = None
    if (raw_comms := body.get("comms_state")) is not None:
        if not isinstance(raw_comms, str):
            return bad_request(
                "INVALID_COMMS_STATE",
                "comms_state must be a string.",
                "Use ONLINE or SILENT_DROP.",
            )
        try:
            parsed_comms = CommsState(raw_comms.strip().upper())
        except ValueError:
            return bad_request(
                "INVALID_COMMS_STATE",
                f"Unknown comms_state '{raw_comms}'.",
                "Use ONLINE or SILENT_DROP.",
            )

    parsed_theft: float | None = None
    if (raw_theft := body.get("theft_bypass_ratio")) is not None:
        if (
            isinstance(raw_theft, bool)
            or not isinstance(raw_theft, (int, float))
            or not math.isfinite(float(raw_theft))
            or not (0.0 <= float(raw_theft) <= 0.95)
        ):
            return bad_request(
                "INVALID_THEFT_RATIO",
                "theft_bypass_ratio must be a finite float in [0.0, 0.95].",
                "Pass a numeric value between 0.0 and 0.95.",
            )
        parsed_theft = float(raw_theft)

    if parsed_breaker is not None:
        br_res = world.causality.set_meter_breaker(meter_serial, parsed_breaker)
        if br_res.is_err:
            return domain_error_response(br_res.unwrap_err())
    if parsed_comms is not None:
        cm_res = world.causality.set_meter_comms((meter_serial,), parsed_comms)
        if cm_res.is_err:
            return domain_error_response(cm_res.unwrap_err())
    if parsed_theft is not None:
        th_res = world.causality.set_meter_theft(meter_serial, parsed_theft)
        if th_res.is_err:
            return domain_error_response(th_res.unwrap_err())

    meter = world.causality.get_meter(meter_serial)
    if meter is None:
        return bad_request(
            "METER_NOT_FOUND",
            f"Unknown meter_serial '{meter_serial}'.",
            "Query GET /twin/topology.",
            status_code=404,
        )
    return JSONResponse(status_code=200, content=meter.to_json_dict())


def handle_retie_service_point(
    world: WorldRuntime,
    service_point_code: str,
    body: JsonDict,
) -> Response:
    sub_id = body.get("substation_id")
    fdr_id = body.get("feeder_id")
    tx_id = body.get("transformer_id")
    phase = body.get("phase_configuration", "A")
    if not all(isinstance(v, str) and v.strip() for v in (sub_id, fdr_id, tx_id, phase)):
        return bad_request(
            "INVALID_RETIE_PAYLOAD",
            "substation_id, feeder_id, and transformer_id must be non-empty strings.",
            "Provide substation_id, feeder_id, and transformer_id.",
        )
    eff_dt: datetime | None = None
    if (raw_eff := body.get("effective_at_utc")) is not None:
        if not isinstance(raw_eff, str):
            return bad_request(
                "INVALID_EFFECTIVE_TIMESTAMP",
                "effective_at_utc must be an ISO-8601 string.",
                "Use '2026-06-15T00:00:00Z'.",
            )
        try:
            eff_dt = datetime.fromisoformat(raw_eff.strip().replace("Z", "+00:00"))
        except ValueError:
            return bad_request(
                "INVALID_EFFECTIVE_TIMESTAMP",
                f"Invalid ISO-8601 timestamp '{raw_eff}'.",
                "Use '2026-06-15T00:00:00Z'.",
            )
        if eff_dt.tzinfo is None or eff_dt.utcoffset() is None:
            return bad_request(
                "INVALID_EFFECTIVE_TIMESTAMP",
                "effective_at_utc must include an explicit timezone offset (e.g. 'Z' or '+00:00').",
                "Use UTC format like '2026-06-15T00:00:00Z'.",
            )
    res = world.causality.retie_service_point(
        service_point_code,
        substation_id=str(sub_id).strip(),
        feeder_id=str(fdr_id).strip(),
        transformer_id=str(tx_id).strip(),
        phase_configuration=str(phase).strip(),
        effective_at_utc=eff_dt,
    )
    if res.is_err:
        return domain_error_response(res.unwrap_err())
    return JSONResponse(status_code=200, content=res.unwrap().to_json_dict())


__all__ = [
    "bad_request",
    "domain_error_response",
    "handle_create_namespace",
    "handle_retie_service_point",
    "handle_update_meter_state",
    "resolve_world",
]
