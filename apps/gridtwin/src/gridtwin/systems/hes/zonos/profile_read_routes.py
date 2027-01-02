"""ZONOS HESDB and live-meter on-demand profile read ASGI routes for the ZONOS simulator."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from connectors.apps.zonos.entities.profiles import (
    ZONOS_HESDB_PROFILE_READ_PATH,
    ZONOS_METER_PROFILE_READ_PATH,
)
from energy.domain.models import ObisCode, ProfileCommandDestination
from gridtwin.domain.assets import CommsState, MeterBreakerState
from gridtwin.systems.common.http_parsing import (
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
    parse_optional_str,
)
from gridtwin.systems.hes.zonos._async_callback import (
    ZonosAsyncCallbackMode,
    ZonosCallbackTransport,
)
from gridtwin.systems.hes.zonos.profile_read_fixtures import build_zonos_profile_captures
from gridtwin.world.world_runtime import WorldRuntime
from seedwork import JsonDict, generate_id, utc_now

if TYPE_CHECKING:
    from gridtwin.systems.hes.zonos.server import ZonosSimulatorState

ZONOS_ERR_EXTRA: dict[str, object] = {"success": False}
_NODATA_PREFIX = "NODATA-"
_FAIL_PREFIX = "FAIL-"


class _ZonosProfileError(StrEnum):
    MISSING_DEVICE_ID = "MISSING_DEVICE_ID"
    INVALID_PROFILE_OBIS = "INVALID_PROFILE_OBIS"
    METER_UNREACHABLE = "METER_UNREACHABLE"


@dataclass(frozen=True)
class ZonosProfileReadRecord:
    """Recorded on-demand profile read dispatched to the ZONOS simulator."""

    destination: ProfileCommandDestination
    device_id: str
    profile_obis: str
    from_utc: datetime | None
    to_utc: datetime | None
    capture_count: int
    hes_job_id: str | None = None


def attach_zonos_profile_read_routes(
    app: FastAPI,
    *,
    state: ZonosSimulatorState,
    clock: Callable[[], datetime] = utc_now,
    world: WorldRuntime | None = None,
) -> None:
    """Attach HESDB and live-meter on-demand profile read endpoints to the ZONOS ASGI app."""
    resolved_clock = world.clock if world is not None else clock

    async def _handle_profile_read(
        request: Request,
        *,
        destination: ProfileCommandDestination,
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label="ZONOS",
            extra_error_fields=ZONOS_ERR_EXTRA,
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        dev_res = parse_optional_str(
            raw_body.get("deviceId"),
            field_name="deviceId",
            extra_error_fields=ZONOS_ERR_EXTRA,
        )
        if dev_res.is_err:
            return dev_res.unwrap_err()
        device_id = dev_res.unwrap()
        if not device_id:
            return JSONResponse(
                status_code=400,
                content={
                    "success": False,
                    "error": _ZonosProfileError.MISSING_DEVICE_ID.value,
                    "message": "deviceId is required.",
                },
            )

        obis_str_res = parse_optional_str(
            raw_body.get("profileObis"),
            field_name="profileObis",
            extra_error_fields=ZONOS_ERR_EXTRA,
        )
        if obis_str_res.is_err:
            return obis_str_res.unwrap_err()
        parsed_obis = ObisCode.parse(obis_str_res.unwrap())
        if parsed_obis.is_err:
            return JSONResponse(
                status_code=400,
                content={
                    "success": False,
                    "error": _ZonosProfileError.INVALID_PROFILE_OBIS.value,
                    "message": parsed_obis.unwrap_err().message,
                },
            )
        canonical_obis = parsed_obis.unwrap().canonical

        now_utc = resolved_clock()
        from_utc: datetime | None = None
        if raw_body.get("fromUtc") is not None:
            from_res = parse_iso_utc(
                raw_body.get("fromUtc"),
                field_name="fromUtc",
                default=now_utc,
                extra_error_fields=ZONOS_ERR_EXTRA,
            )
            if from_res.is_err:
                return from_res.unwrap_err()
            from_utc = from_res.unwrap()

        to_utc: datetime | None = None
        if raw_body.get("toUtc") is not None:
            to_res = parse_iso_utc(
                raw_body.get("toUtc"),
                field_name="toUtc",
                default=now_utc,
                extra_error_fields=ZONOS_ERR_EXTRA,
            )
            if to_res.is_err:
                return to_res.unwrap_err()
            to_utc = to_res.unwrap()

        if device_id.upper().startswith(_FAIL_PREFIX):
            return JSONResponse(
                status_code=503,
                content={
                    "success": False,
                    "error": _ZonosProfileError.METER_UNREACHABLE.value,
                    "message": f"Simulated HES failure for {device_id}.",
                },
            )

        live_meter = world.causality.get_meter(device_id) if world is not None else None
        if live_meter is not None and live_meter.comms_state is CommsState.SILENT_DROP:
            return JSONResponse(
                status_code=503,
                content={
                    "success": False,
                    "error": _ZonosProfileError.METER_UNREACHABLE.value,
                    "message": f"Meter '{device_id}' is in SILENT_DROP comms state.",
                },
            )

        captures: list[JsonDict] = (
            []
            if device_id.upper().startswith(_NODATA_PREFIX)
            else build_zonos_profile_captures(
                profile_obis_canonical=canonical_obis,
                device_id=device_id,
                from_utc=from_utc,
                to_utc=to_utc,
                now_utc=now_utc,
            )
        )
        if live_meter is not None and world is not None and captures:
            reading_res = world.causality.sample_meter_reading(
                live_meter.meter_serial,
                timestamp_utc=now_utc,
            )
            if reading_res.is_ok:
                reading = reading_res.unwrap()
                if reading.breaker_state is not MeterBreakerState.CLOSED:
                    for cap in captures:
                        cap["relayState"] = "RELAY_OPEN"
                        for key, val in list(cap.items()):
                            if isinstance(val, (int, float)) and not isinstance(val, bool):
                                cap[key] = 0.0
        is_async_mode = state.async_profile_config.mode is not ZonosAsyncCallbackMode.SYNC
        hes_job_id = generate_id("zonos_job") if is_async_mode else None
        state.profile_read_requests.append(
            ZonosProfileReadRecord(
                destination=destination,
                device_id=device_id,
                profile_obis=canonical_obis,
                from_utc=from_utc,
                to_utc=to_utc,
                capture_count=len(captures),
                hes_job_id=hes_job_id,
            )
        )
        if is_async_mode and hes_job_id is not None:
            state.async_scheduler.schedule(
                config=state.async_profile_config,
                hes_job_id=hes_job_id,
                profile_obis_canonical=canonical_obis,
                captures=captures,
                destination=destination,
                clock=resolved_clock,
            )
            return JSONResponse(
                status_code=202,
                content={
                    "success": True,
                    "accepted": True,
                    "hesJobId": hes_job_id,
                    "deviceId": device_id,
                    "profileObis": canonical_obis,
                    "destination": destination.value,
                },
            )
        return JSONResponse(status_code=200, content=[{"success": True, "value": captures}])

    @app.get("/twin/async-profile-config")
    async def get_async_profile_config() -> JSONResponse:
        cfg = state.async_profile_config
        return JSONResponse(
            status_code=200,
            content={
                "mode": cfg.mode.value,
                "transport": cfg.transport.value,
                "callback_url": cfg.callback_url,
                "has_secret": bool(cfg.callback_secret),
                "kafka_bootstrap_servers": cfg.kafka_bootstrap_servers,
                "kafka_topic": cfg.kafka_topic,
                "delay_seconds": cfg.delay_seconds,
                "callbacks_sent": state.async_scheduler.deliveries.total_count,
            },
        )

    @app.put("/twin/async-profile-config")
    async def update_async_profile_config(request: Request) -> Response:
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()
        raw_mode = str(body.get("mode", state.async_profile_config.mode.value)).strip().upper()
        try:
            mode = ZonosAsyncCallbackMode(raw_mode)
        except ValueError:
            return JSONResponse(
                status_code=400,
                content={"error": "INVALID_MODE", "message": f"Unknown mode '{raw_mode}'."},
            )
        raw_transport = (
            str(body.get("transport", state.async_profile_config.transport.value)).strip().upper()
        )
        try:
            transport = ZonosCallbackTransport(raw_transport)
        except ValueError:
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_TRANSPORT",
                    "message": f"Unknown transport '{raw_transport}'.",
                },
            )
        cfg = state.async_profile_config
        cfg.mode = mode
        cfg.transport = transport
        if "callback_url" in body:
            raw_url = body["callback_url"]
            cfg.callback_url = (
                str(raw_url).strip() if isinstance(raw_url, str) and raw_url.strip() else None
            )
        if "callback_secret" in body:
            raw_sec = body["callback_secret"]
            cfg.callback_secret = str(raw_sec) if isinstance(raw_sec, str) and raw_sec else None
        if "kafka_bootstrap_servers" in body:
            raw_bs = body["kafka_bootstrap_servers"]
            cfg.kafka_bootstrap_servers = (
                str(raw_bs).strip() if isinstance(raw_bs, str) and raw_bs.strip() else None
            )
        if "kafka_topic" in body:
            raw_topic = body["kafka_topic"]
            cfg.kafka_topic = (
                str(raw_topic).strip() if isinstance(raw_topic, str) and raw_topic.strip() else None
            )
        if "delay_seconds" in body and isinstance(body["delay_seconds"], (int, float)):
            cfg.delay_seconds = max(0.0, min(float(body["delay_seconds"]), 30.0))
        return JSONResponse(
            status_code=200,
            content={
                "mode": cfg.mode.value,
                "transport": cfg.transport.value,
                "callback_url": cfg.callback_url,
                "has_secret": bool(cfg.callback_secret),
                "kafka_bootstrap_servers": cfg.kafka_bootstrap_servers,
                "kafka_topic": cfg.kafka_topic,
                "delay_seconds": cfg.delay_seconds,
            },
        )

    @app.post(ZONOS_HESDB_PROFILE_READ_PATH)
    async def read_hesdb_profile(request: Request) -> Response:
        return await _handle_profile_read(request, destination=ProfileCommandDestination.HESDB)

    @app.post(ZONOS_METER_PROFILE_READ_PATH)
    async def read_meter_profile(request: Request) -> Response:
        return await _handle_profile_read(request, destination=ProfileCommandDestination.METER)


__all__ = ["ZONOS_ERR_EXTRA", "ZonosProfileReadRecord", "attach_zonos_profile_read_routes"]
