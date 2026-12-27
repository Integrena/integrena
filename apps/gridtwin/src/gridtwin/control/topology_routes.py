"""FastAPI Control Plane routes for live utility overview, topology physics, causality & namespaces."""

from __future__ import annotations

from collections.abc import Callable

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.control.topology_handlers import (
    bad_request,
    domain_error_response,
    handle_create_namespace,
    handle_retie_service_point,
    handle_update_meter_state,
    resolve_world,
)
from gridtwin.systems.common.http_parsing import parse_json_object
from gridtwin.world import DEFAULT_UTILITY_ID, WorldRuntimeManager

_AdminCheck = Callable[[Request], JSONResponse | None]


def attach_topology_routes(
    app: FastAPI,
    world_manager: WorldRuntimeManager,
    *,
    check_admin: _AdminCheck,
) -> None:
    """Attach /overview, /topology, /namespaces, and closed-loop causality endpoints to /twin."""

    @app.get("/overview")
    async def get_overview(utility_id: str = Query(default=DEFAULT_UTILITY_ID)) -> Response:
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        snap = world.overview_snapshot()
        snap["namespaces"] = list(world_manager.list_utility_ids())
        return JSONResponse(status_code=200, content=snap)

    @app.get("/topology")
    async def get_topology(
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
        limit_meters: int = Query(default=100, ge=1, le=5_000),
    ) -> Response:
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        return JSONResponse(
            status_code=200, content=world.topology_snapshot(limit_meters=limit_meters)
        )

    @app.get("/namespaces")
    async def list_namespaces() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={"namespaces": list(world_manager.list_utility_ids())},
        )

    @app.post("/namespaces")
    async def create_namespace(request: Request) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        return handle_create_namespace(world_manager, body_res.unwrap())

    @app.post("/topology/transformers/{transformer_id}/trip")
    async def trip_transformer(
        transformer_id: str,
        request: Request,
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
    ) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        res = world.causality.trip_transformer(transformer_id)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        return JSONResponse(status_code=200, content=res.unwrap().to_json_dict())

    @app.post("/topology/transformers/{transformer_id}/restore")
    async def restore_transformer(
        transformer_id: str,
        request: Request,
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
    ) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        res = world.causality.restore_transformer(transformer_id)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        closed = res.unwrap()
        return JSONResponse(
            status_code=200,
            content={
                "status": "restored",
                "transformer_id": transformer_id,
                "outage": closed.to_json_dict() if closed is not None else None,
            },
        )

    @app.post("/topology/feeders/{feeder_id}/trip")
    async def trip_feeder(
        feeder_id: str,
        request: Request,
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
    ) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        res = world.causality.trip_feeder(feeder_id)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        return JSONResponse(status_code=200, content=res.unwrap().to_json_dict())

    @app.post("/topology/feeders/{feeder_id}/restore")
    async def restore_feeder(
        feeder_id: str,
        request: Request,
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
    ) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        res = world.causality.restore_feeder(feeder_id)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        closed = res.unwrap()
        return JSONResponse(
            status_code=200,
            content={
                "status": "restored",
                "feeder_id": feeder_id,
                "outage": closed.to_json_dict() if closed is not None else None,
            },
        )

    @app.post("/topology/meters/{meter_serial}/state")
    async def update_meter_state(
        meter_serial: str,
        request: Request,
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
    ) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        return handle_update_meter_state(world, meter_serial, body_res.unwrap())

    @app.post("/topology/service-points/{service_point_code}/retie")
    async def retie_service_point(
        service_point_code: str,
        request: Request,
        utility_id: str = Query(default=DEFAULT_UTILITY_ID),
    ) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        world, err = resolve_world(world_manager, utility_id)
        if err is not None or world is None:
            return err or bad_request(
                "NOT_FOUND", "Unknown utility.", "Check /twin/namespaces.", status_code=404
            )
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        return handle_retie_service_point(world, service_point_code, body_res.unwrap())


__all__ = ["attach_topology_routes"]
