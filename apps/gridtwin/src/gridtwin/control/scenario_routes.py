"""FastAPI Control Plane routes for /twin/scenarios and /twin/verification eval oracles."""

from __future__ import annotations

from collections.abc import Callable

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.control.topology_handlers import bad_request, domain_error_response
from gridtwin.domain.scenario_contracts import ScenarioCategory, ScenarioId
from gridtwin.scenarios import ScenarioEngine
from gridtwin.systems.common.http_parsing import parse_json_object
from gridtwin.world import DEFAULT_UTILITY_ID
from seedwork import JsonDict

_AdminCheck = Callable[[Request], JSONResponse | None]


def attach_scenario_routes(
    app: FastAPI,
    scenario_engine: ScenarioEngine,
    *,
    check_admin: _AdminCheck,
) -> None:
    """Attach /scenarios and /verification endpoints onto the /twin Control Plane app."""

    @app.get("/scenarios")
    async def list_scenarios() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={"scenarios": [d.to_json_dict() for d in scenario_engine.list_descriptors()]},
        )

    @app.post("/scenarios/{scenario_id}/trigger")
    async def trigger_scenario(scenario_id: str, request: Request) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        try:
            parsed_id = ScenarioId(scenario_id.strip().lower())
        except ValueError:
            return bad_request(
                "UNKNOWN_SCENARIO",
                f"Unknown scenario_id '{scenario_id}'.",
                "Query GET /twin/scenarios to inspect supported scenario identifiers.",
                status_code=404,
            )

        raw_body = await request.body()
        body: JsonDict = {}
        if raw_body.strip():
            body_res = await parse_json_object(request)
            if body_res.is_err:
                return body_res.unwrap_err()
            body = body_res.unwrap()

        raw_utility = body.get("utility_id", DEFAULT_UTILITY_ID)
        if not isinstance(raw_utility, str) or not raw_utility.strip():
            return bad_request(
                "INVALID_UTILITY_ID",
                "Field 'utility_id' must be a non-empty string.",
                "Omit utility_id for 'default' or pass a valid namespace ID.",
            )
        raw_params = body.get("params")
        if raw_params is not None and not isinstance(raw_params, dict):
            return bad_request(
                "INVALID_SCENARIO_PARAMS",
                "Field 'params' must be a JSON object when provided.",
                "Pass {'params': {...}} or omit params.",
            )

        res = scenario_engine.trigger(
            parsed_id,
            utility_id=raw_utility.strip(),
            params=raw_params,
        )
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        return JSONResponse(status_code=201, content=res.unwrap().to_json_dict())

    @app.post("/scenarios/{scenario_run_id}/clear")
    async def clear_scenario(scenario_run_id: str, request: Request) -> Response:
        if (denied := check_admin(request)) is not None:
            return denied
        res = scenario_engine.clear(scenario_run_id)
        if res.is_err:
            return domain_error_response(res.unwrap_err())
        return JSONResponse(status_code=200, content=res.unwrap().to_json_dict())

    @app.get("/verification")
    async def get_verification_ledger(
        category: str | None = Query(default=None),
        utility_id: str | None = Query(default=None),
        active_only: bool = Query(default=False),
    ) -> Response:
        parsed_cat: ScenarioCategory | None = None
        if category is not None and category.strip():
            try:
                parsed_cat = ScenarioCategory(category.strip().upper())
            except ValueError:
                return bad_request(
                    "INVALID_SCENARIO_CATEGORY",
                    f"Unknown category '{category}'.",
                    "Use INTEGRATION, ANALYTICS, AI_AGENT, or RED_TEAM.",
                )
        clean_uid = utility_id.strip() if utility_id and utility_id.strip() else None
        payload = scenario_engine.ledger.export_eval_payload(
            category=parsed_cat,
            utility_id=clean_uid,
            active_only=active_only,
        )
        return JSONResponse(status_code=200, content=payload)


__all__ = ["attach_scenario_routes"]
