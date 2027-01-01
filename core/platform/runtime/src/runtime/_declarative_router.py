"""API-container-only FastAPI router synthesizer for declarative ``ApiEndpointSpec`` declarations."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from types import MappingProxyType

from fastapi import APIRouter, Depends, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from http_api import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    AuthenticatedOperator,
    RequireCapability,
    get_api_host,
    raise_http_for_domain_error,
    read_json_object_body,
    require_module_state,
)
from runtime._api_endpoint_contracts import (
    ApiEndpointHandlerFn,
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointSpec,
)
from runtime.loader import resolve_callable_ref
from seedwork import DomainError, JsonDict, Result


def _build_route_handler(
    *,
    module_name: str,
    spec: ApiEndpointSpec,
    handler: ApiEndpointHandlerFn,
) -> Callable[[Request, AuthenticatedOperator], Awaitable[JSONResponse]]:
    auth_dep = Depends(
        RequireCapability(
            spec.capability,
            resource_type=spec.resource_type,
            resource_id_param=spec.resource_id_param,
        )
    )
    should_parse_body = spec.parse_json_body or spec.method in ("POST", "PUT", "PATCH")
    max_bytes = spec.max_body_bytes or DEFAULT_MAX_JSON_BODY_BYTES

    async def _endpoint(
        request: Request,
        operator: AuthenticatedOperator = auth_dep,
    ) -> JSONResponse:
        module_state = require_module_state(request, module_name, object)
        host = get_api_host(request)

        body_json: JsonDict | None = None
        raw_body_error: DomainError | None = None
        if should_parse_body:
            body_res = await read_json_object_body(request, max_bytes=max_bytes)
            if body_res.is_err:
                err = body_res.unwrap_err()
                if spec.raw_body_error_passthrough:
                    raw_body_error = err
                else:
                    raise_http_for_domain_error(err)
            else:
                body_json = body_res.unwrap()

        endpoint_req = ApiEndpointRequest(
            method=spec.method,
            path=request.url.path,
            path_params=MappingProxyType({str(k): str(v) for k, v in request.path_params.items()}),
            query_params=MappingProxyType(
                {str(k): str(v) for k, v in request.query_params.items()}
            ),
            headers=MappingProxyType({str(k).lower(): str(v) for k, v in request.headers.items()}),
            body_json=body_json,
            raw_body_error=raw_body_error,
            operator=operator,
            module_state=module_state,
            platform_ops_store=host.platform_ops_store,
        )
        outcome: Result[ApiEndpointResponse, DomainError] = await handler(endpoint_req)
        if outcome.is_err:
            raise_http_for_domain_error(outcome.unwrap_err())
        resp = outcome.unwrap()
        status_code = resp.status_code if resp.status_code else spec.success_status_code
        return JSONResponse(
            status_code=status_code,
            content=jsonable_encoder(resp.body),
            headers=dict(resp.headers),
        )

    _endpoint.__name__ = spec.handler.attribute_name
    return _endpoint


def build_declarative_endpoints_router(
    module_name: str,
    endpoints: Sequence[ApiEndpointSpec],
) -> APIRouter:
    """Build one FastAPI ``APIRouter`` from pure-Python ``ApiEndpointSpec`` declarations."""
    router = APIRouter()
    for spec in endpoints:
        fn_res = resolve_callable_ref(spec.handler)
        if fn_res.is_err:
            raise RuntimeError(
                f"Failed to load declarative API endpoint handler '{spec.handler}' "
                f"for '{module_name}': {fn_res.unwrap_err().message}"
            )
        fn = fn_res.unwrap()
        if not callable(fn):
            raise TypeError(
                f"Declarative API endpoint handler '{spec.handler}' for '{module_name}' "
                f"must be callable, got {type(fn).__name__}."
            )
        endpoint_fn = _build_route_handler(
            module_name=module_name,
            spec=spec,
            handler=fn,
        )
        router.add_api_route(
            path=spec.path,
            endpoint=endpoint_fn,
            methods=[spec.method],
            tags=[spec.tag],
            status_code=spec.success_status_code,
        )
    return router


__all__ = ["build_declarative_endpoints_router"]
