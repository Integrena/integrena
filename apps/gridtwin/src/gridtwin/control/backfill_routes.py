"""FastAPI Control Plane routes for /twin/backfill streaming historical data generation."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.backfill import BackfillService
from gridtwin.control.topology_handlers import bad_request, domain_error_response
from gridtwin.domain.scenario_contracts import BackfillMode, BackfillRequest
from gridtwin.systems.common.http_parsing import parse_json_object
from gridtwin.world import DEFAULT_UTILITY_ID
from seedwork import JsonDict

_AdminCheck = Callable[[Request], JSONResponse | None]


def _parse_backfill_request(body: JsonDict) -> tuple[BackfillRequest | None, JSONResponse | None]:
    raw_utility = body.get("utility_id", DEFAULT_UTILITY_ID)
    if not isinstance(raw_utility, str) or not raw_utility.strip():
        return None, bad_request(
            "INVALID_UTILITY_ID",
            "Field 'utility_id' must be a non-empty string.",
            "Omit utility_id for 'default' or pass a valid utility namespace.",
        )

    raw_mode = body.get("mode", BackfillMode.BRONZE_DROP.value)
    if not isinstance(raw_mode, str):
        return None, bad_request(
            "INVALID_BACKFILL_MODE",
            "Field 'mode' must be a string.",
            "Use BRONZE_DROP or IN_PROCESS_NORMALIZER.",
        )
    try:
        mode = BackfillMode(raw_mode.strip().upper())
    except ValueError:
        return None, bad_request(
            "INVALID_BACKFILL_MODE",
            f"Unknown backfill mode '{raw_mode}'.",
            "Use BRONZE_DROP or IN_PROCESS_NORMALIZER.",
        )

    raw_days = body.get("days", 7)
    if isinstance(raw_days, bool) or not isinstance(raw_days, int):
        return None, bad_request(
            "INVALID_BACKFILL_DAYS",
            "Field 'days' must be an integer in [1, 365].",
            "Pass an integer such as 7 or 30.",
        )

    raw_interval = body.get("interval_minutes", 15)
    if isinstance(raw_interval, bool) or not isinstance(raw_interval, int):
        return None, bad_request(
            "INVALID_INTERVAL_MINUTES",
            "Field 'interval_minutes' must be one of 5, 15, 30, or 60.",
            "Pass 15 for standard AMI 15-minute intervals.",
        )

    raw_chunk = body.get("chunk_rows", 50_000)
    if isinstance(raw_chunk, bool) or not isinstance(raw_chunk, int):
        return None, bad_request(
            "INVALID_CHUNK_ROWS",
            "Field 'chunk_rows' must be a positive integer <= 250000.",
            "Pass an integer such as 50000.",
        )

    raw_max_meters = body.get("max_meters")
    if raw_max_meters is not None and (
        isinstance(raw_max_meters, bool) or not isinstance(raw_max_meters, int)
    ):
        return None, bad_request(
            "INVALID_MAX_METERS",
            "Field 'max_meters' must be a positive integer or null.",
            "Omit max_meters or pass an integer >= 1.",
        )

    raw_late = body.get("include_late_arrivals", False)
    if not isinstance(raw_late, bool):
        return None, bad_request(
            "INVALID_INCLUDE_LATE_ARRIVALS",
            "Field 'include_late_arrivals' must be a boolean.",
            "Pass true or false.",
        )

    raw_poison = body.get("inject_poison_rows", 0)
    if isinstance(raw_poison, bool) or not isinstance(raw_poison, int):
        return None, bad_request(
            "INVALID_INJECT_POISON_ROWS",
            "Field 'inject_poison_rows' must be a non-negative integer.",
            "Pass 0 or a positive count of poison-pill rows.",
        )

    start_utc: datetime | None = None
    if (raw_start := body.get("start_utc")) is not None:
        if not isinstance(raw_start, str):
            return None, bad_request(
                "INVALID_START_UTC",
                "Field 'start_utc' must be an ISO-8601 UTC string.",
                "Use format '2026-06-01T00:00:00Z'.",
            )
        try:
            start_utc = datetime.fromisoformat(raw_start.strip().replace("Z", "+00:00"))
        except ValueError:
            return None, bad_request(
                "INVALID_START_UTC",
                f"Invalid ISO-8601 timestamp '{raw_start}'.",
                "Use format '2026-06-01T00:00:00Z'.",
            )
        if start_utc.tzinfo is None or start_utc.utcoffset() is None:
            return None, bad_request(
                "INVALID_START_UTC",
                "start_utc must include an explicit timezone offset (e.g. 'Z' or '+00:00').",
                "Use UTC format like '2026-06-01T00:00:00Z'.",
            )

    try:
        req = BackfillRequest(
            utility_id=raw_utility.strip(),
            mode=mode,
            days=raw_days,
            start_utc=start_utc,
            interval_minutes=raw_interval,
            chunk_rows=raw_chunk,
            max_meters=raw_max_meters,
            include_late_arrivals=raw_late,
            inject_poison_rows=raw_poison,
        )
    except ValueError as exc:
        return None, bad_request(
            "INVALID_BACKFILL_REQUEST",
            str(exc),
            "Review days (1..365), interval_minutes (5/15/30/60), and chunk_rows (1..250000).",
        )
    return req, None


def attach_backfill_routes(
    app: FastAPI,
    backfill_service: BackfillService,
    *,
    check_admin: _AdminCheck,
) -> None:
    """Attach /backfill endpoints onto the /twin Control Plane app."""

    @app.get("/backfill")
    async def list_backfill_jobs() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={"jobs": [job.to_json_dict() for job in backfill_service.list_jobs()]},
        )

    @app.get("/backfill/{job_id}")
    async def get_backfill_job(job_id: str) -> Response:
        res = backfill_service.get_job(job_id)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        return JSONResponse(status_code=200, content=res.unwrap().to_json_dict())

    @app.post("/backfill")
    async def start_backfill(request: Request) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        raw_body = await request.body()
        body: JsonDict = {}
        if raw_body.strip():
            body_res = await parse_json_object(request)
            if body_res.is_err:
                return body_res.unwrap_err()
            body = body_res.unwrap()

        req, err = _parse_backfill_request(body)
        if err is not None or req is None:
            return err or bad_request(
                "INVALID_BACKFILL_REQUEST",
                "Invalid backfill request payload.",
                "Provide valid JSON parameters.",
            )
        res = await backfill_service.run(req)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        return JSONResponse(status_code=201, content=res.unwrap().to_json_dict())


__all__ = ["attach_backfill_routes"]
