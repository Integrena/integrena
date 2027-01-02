"""Unit tests for FastAPI-free ApiEndpointSpec mounting via runtime/_declarative_router."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from authz import PlatformCapability
from http_api import ApiHostServices, ApiModuleExtensions
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    ApiEndpointSpec,
    CallableRef,
    parse_body_str,
    parse_query_int,
)
from runtime._declarative_router import build_declarative_endpoints_router
from seedwork import ConflictError, Result

from ._oidc_harness import OidcTestHarness


@dataclass(frozen=True)
class _DemoModuleState:
    greeting: str = "hello"


async def demo_list_items(req: ApiEndpointRequest) -> ApiEndpointResult:
    limit_res = parse_query_int(req.query_params, "limit", default=10, ge=1, le=50)
    if limit_res.is_err:
        return Result.fail(limit_res.unwrap_err())
    state = req.module_state
    greeting = state.greeting if isinstance(state, _DemoModuleState) else "missing"
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={"greeting": greeting, "limit": limit_res.unwrap()},
        )
    )


async def demo_create_item(req: ApiEndpointRequest) -> ApiEndpointResult:
    name_res = parse_body_str(req.body_json, "name", min_length=2, max_length=32)
    if name_res.is_err:
        return Result.fail(name_res.unwrap_err())
    name = name_res.unwrap()
    if name == "duplicate":
        return Result.fail(ConflictError(code="ITEM_EXISTS", message="Item already exists."))
    return Result.ok(
        ApiEndpointResponse(
            status_code=201,
            body={"created": name},
            headers={"X-Custom-Header": "ok"},
        )
    )


async def demo_raw_passthrough(req: ApiEndpointRequest) -> ApiEndpointResult:
    if req.raw_body_error is not None:
        return Result.ok(
            ApiEndpointResponse(
                status_code=400,
                body={"custom_error_code": req.raw_body_error.code},
            )
        )
    return Result.ok(ApiEndpointResponse(status_code=202, body={"accepted": req.body_json}))


def _build_demo_app() -> tuple[TestClient, OidcTestHarness]:
    harness = OidcTestHarness()
    app = FastAPI()
    app.state.api_host = ApiHostServices(
        authz_runtime=harness.authz_runtime,
        module_extensions=ApiModuleExtensions(
            module_state=MappingProxyType({"demo": _DemoModuleState(greeting="hi")})
        ),
    )
    specs = (
        ApiEndpointSpec(
            method="GET",
            path="/api/v1/demo/items",
            handler=CallableRef(__name__, "demo_list_items"),
            capability=PlatformCapability.OPS_VIEWER.value,
            resource_type="demo_item",
            tag="demo",
        ),
        ApiEndpointSpec(
            method="POST",
            path="/api/v1/demo/items",
            handler=CallableRef(__name__, "demo_create_item"),
            capability=PlatformCapability.OPS_OPERATOR.value,
            resource_type="demo_item",
            tag="demo",
            success_status_code=201,
            parse_json_body=True,
        ),
        ApiEndpointSpec(
            method="POST",
            path="/api/v1/demo/raw",
            handler=CallableRef(__name__, "demo_raw_passthrough"),
            capability=PlatformCapability.OPS_OPERATOR.value,
            resource_type="demo_item",
            tag="demo",
            success_status_code=202,
            parse_json_body=True,
            raw_body_error_passthrough=True,
        ),
    )
    app.include_router(build_declarative_endpoints_router("demo", specs))
    return TestClient(app), harness


@pytest.mark.unit
def test_declarative_endpoints_enforce_authz_domain_error_mapping() -> None:
    client, harness = _build_demo_app()
    viewer = harness.mint_token("usr_viewer")
    operator = harness.mint_token("usr_operator")

    # 401 when unauthenticated
    assert client.get("/api/v1/demo/items").status_code == 401

    # 200 with parsed query int + module state
    ok_get = client.get(
        "/api/v1/demo/items?limit=25", headers={"Authorization": f"Bearer {viewer}"}
    )
    assert ok_get.status_code == 200
    assert ok_get.json() == {"greeting": "hi", "limit": 25}

    # 422 on invalid query int range
    bad_q = client.get(
        "/api/v1/demo/items?limit=999", headers={"Authorization": f"Bearer {viewer}"}
    )
    assert bad_q.status_code == 422

    # 403 when viewer lacks OPS_OPERATOR capability
    forbid = client.post(
        "/api/v1/demo/items",
        json={"name": "meter-1"},
        headers={"Authorization": f"Bearer {viewer}"},
    )
    assert forbid.status_code == 403

    # 201 + custom header on operator write
    created = client.post(
        "/api/v1/demo/items",
        json={"name": "meter-1"},
        headers={"Authorization": f"Bearer {operator}"},
    )
    assert created.status_code == 201
    assert created.json() == {"created": "meter-1"}
    assert created.headers["x-custom-header"] == "ok"

    # 409 mapped automatically from ConflictError
    dup = client.post(
        "/api/v1/demo/items",
        json={"name": "duplicate"},
        headers={"Authorization": f"Bearer {operator}"},
    )
    assert dup.status_code == 409

    # raw_body_error_passthrough lets handler format custom error envelope on bad JSON
    raw_bad = client.post(
        "/api/v1/demo/raw",
        content=b"{not-json",
        headers={
            "Authorization": f"Bearer {operator}",
            "Content-Type": "application/json",
        },
    )
    assert raw_bad.status_code == 400
    assert "custom_error_code" in raw_bad.json()
