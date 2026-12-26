"""FastAPI Control Plane routes for inspecting, configuring, and stepping GridTwin's SimulationClock."""

from __future__ import annotations

import math
from collections.abc import Callable
from datetime import datetime, timedelta

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.domain.clock import (
    MAX_ADVANCE_SECONDS,
    MAX_SPEED_MULTIPLIER,
    ClockMode,
    ClockSnapshot,
    SimulationClock,
)
from gridtwin.systems.common.http_helpers import parse_json_object


def _snapshot_payload(snap: ClockSnapshot) -> dict[str, object]:
    return {
        "mode": snap.mode.value,
        "current_utc": snap.current_utc.isoformat(),
        "speed_multiplier": snap.speed_multiplier,
    }


def _bad_request(code: str, message: str, remediation_hint: str) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={
            "error": code,
            "message": message,
            "remediation_hint": remediation_hint,
        },
    )


def attach_clock_routes(
    app: FastAPI,
    clock: SimulationClock,
    *,
    check_admin: Callable[[Request], JSONResponse | None],
) -> None:
    """Register GET /clock, PATCH /clock, and POST /clock/step on the /twin Control Plane app."""

    @app.get("/clock")
    async def get_clock() -> JSONResponse:
        return JSONResponse(status_code=200, content=_snapshot_payload(clock.snapshot()))

    @app.patch("/clock")
    async def patch_clock(request: Request) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        mode_val: ClockMode | None = None
        raw_mode = body.get("mode")
        if raw_mode is not None:
            if not isinstance(raw_mode, str):
                return _bad_request(
                    "INVALID_CLOCK_MODE",
                    "mode must be a string.",
                    "Provide one of LIVE_REALTIME, LIVE_ACCELERATED, FROZEN, or BACKFILL.",
                )
            try:
                mode_val = ClockMode(raw_mode.strip().upper())
            except ValueError:
                return _bad_request(
                    "INVALID_CLOCK_MODE",
                    f"Unknown clock mode '{raw_mode}'.",
                    "Provide one of LIVE_REALTIME, LIVE_ACCELERATED, FROZEN, or BACKFILL.",
                )

        speed_val: float | None = None
        raw_speed = body.get("speed_multiplier")
        if raw_speed is not None:
            if (
                isinstance(raw_speed, bool)
                or not isinstance(raw_speed, (int, float))
                or not math.isfinite(float(raw_speed))
            ):
                return _bad_request(
                    "INVALID_SPEED",
                    "speed_multiplier must be a finite positive number.",
                    f"Provide a finite number in (0, {MAX_SPEED_MULTIPLIER}].",
                )
            speed_val = float(raw_speed)

        set_time: datetime | None = None
        raw_time = body.get("set_time_utc")
        if raw_time is not None:
            if not isinstance(raw_time, str):
                return _bad_request(
                    "INVALID_TIMESTAMP",
                    "set_time_utc must be an ISO-8601 UTC timestamp string.",
                    "Provide an ISO-8601 UTC timestamp such as '2026-06-01T00:00:00Z'.",
                )
            try:
                set_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
            except ValueError:
                return _bad_request(
                    "INVALID_TIMESTAMP",
                    f"Invalid ISO-8601 timestamp '{raw_time}'.",
                    "Provide an ISO-8601 UTC timestamp such as '2026-06-01T00:00:00Z'.",
                )

        try:
            snap = clock.configure(
                mode=mode_val,
                speed_multiplier=speed_val,
                set_time_utc=set_time,
            )
        except ValueError as exc:
            return _bad_request(
                "INVALID_CLOCK_CONFIG",
                str(exc),
                "Verify mode, finite speed_multiplier, and timezone-aware set_time_utc.",
            )
        return JSONResponse(status_code=200, content=_snapshot_payload(snap))

    @app.post("/clock/step")
    async def step_clock(request: Request) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_seconds = body_res.unwrap().get("seconds", 900)
        if (
            isinstance(raw_seconds, bool)
            or not isinstance(raw_seconds, (int, float))
            or not math.isfinite(float(raw_seconds))
            or float(raw_seconds) < 0.0
            or float(raw_seconds) > MAX_ADVANCE_SECONDS
        ):
            return _bad_request(
                "INVALID_STEP_SECONDS",
                f"seconds must be a finite number in [0, {int(MAX_ADVANCE_SECONDS)}].",
                "Provide a bounded non-negative number of seconds (e.g. 900 for 15 minutes).",
            )
        try:
            clock.advance(timedelta(seconds=float(raw_seconds)))
        except (ValueError, OverflowError) as exc:
            return _bad_request(
                "INVALID_STEP_SECONDS",
                str(exc),
                "Provide a bounded non-negative number of seconds (e.g. 900 for 15 minutes).",
            )
        return JSONResponse(status_code=200, content=_snapshot_payload(clock.snapshot()))


__all__ = ["attach_clock_routes"]
