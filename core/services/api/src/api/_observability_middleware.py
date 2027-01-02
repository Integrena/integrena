"""Pure ASGI OpenTelemetry tracing & RED metrics middleware for FastAPI."""

from __future__ import annotations

import asyncio
import time

from fastapi import FastAPI
from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from observability import ObservabilityContainer

HTTP_REQUESTS_COUNTER = "integrena_http_requests_total"
HTTP_DURATION_HISTOGRAM = "integrena_http_request_duration_ms"
UNMATCHED_ROUTE_LABEL = "__unmatched__"

_ASGI_SCOPE_TYPE_HTTP = "http"
_ASGI_EVENT_RESPONSE_START = "http.response.start"
_HEADER_TRACE_ID = b"x-trace-id"
_DEFAULT_HTTP_METHOD = "UNKNOWN"
_DEFAULT_HTTP_PATH = "/"
_INTERNAL_SERVER_ERROR_STATUS = 500
_CLIENT_CLOSED_REQUEST_STATUS = 499

_ATTR_HTTP_METHOD = "http.request.method"
_ATTR_URL_PATH = "url.path"
_ATTR_HTTP_ROUTE = "http.route"
_ATTR_HTTP_STATUS_CODE = "http.response.status_code"
_ATTR_HTTP_CLIENT_CANCELLED = "http.client_cancelled"

_LABEL_METHOD = "method"
_LABEL_ROUTE = "route"
_LABEL_STATUS_CODE = "status_code"


def _resolve_observability(scope: Scope) -> ObservabilityContainer | None:
    app_obj = scope.get("app")
    if not isinstance(app_obj, FastAPI):
        return None
    try:
        candidate = app_obj.state.observability
    except AttributeError:
        return None
    return candidate if isinstance(candidate, ObservabilityContainer) else None


def _resolve_route_label(scope: Scope) -> str:
    """Return bounded FastAPI route template, or sentinel for unmatched paths."""
    route = scope.get("route")
    if isinstance(route, Route) and route.path:
        return route.path
    return UNMATCHED_ROUTE_LABEL


class HttpObservabilityMiddleware:
    """Emit OTLP spans and low-cardinality RED metrics via ObservabilityContainer."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != _ASGI_SCOPE_TYPE_HTTP:
            await self._app(scope, receive, send)
            return

        obs = _resolve_observability(scope)
        if obs is None:
            await self._app(scope, receive, send)
            return

        method = str(scope.get("method", _DEFAULT_HTTP_METHOD))
        raw_path = str(scope.get("path", _DEFAULT_HTTP_PATH))
        status_code = _INTERNAL_SERVER_ERROR_STATUS
        response_started = False
        cancelled = False
        started = time.perf_counter()

        with obs.tracer.start_span(f"HTTP {method}") as span:
            trace_id_hex = span.trace_id_hex()

            async def _capture_send(message: Message) -> None:
                nonlocal status_code, response_started
                if message["type"] == _ASGI_EVENT_RESPONSE_START:
                    response_started = True
                    raw_status = message.get("status", _INTERNAL_SERVER_ERROR_STATUS)
                    if isinstance(raw_status, int):
                        status_code = raw_status
                    if trace_id_hex is not None:
                        existing_headers = list(message.get("headers", []))
                        if not any(k.lower() == _HEADER_TRACE_ID for k, _ in existing_headers):
                            existing_headers.append(
                                (_HEADER_TRACE_ID, trace_id_hex.encode("ascii"))
                            )
                            message = {**message, "headers": existing_headers}
                await send(message)

            span.set_attribute(_ATTR_HTTP_METHOD, method)
            span.set_attribute(_ATTR_URL_PATH, raw_path)
            try:
                await self._app(scope, receive, _capture_send)
            except asyncio.CancelledError:
                cancelled = True
                if not response_started:
                    status_code = _CLIENT_CLOSED_REQUEST_STATUS
                span.set_attribute(_ATTR_HTTP_CLIENT_CANCELLED, True)
                raise
            except Exception as exc:
                span.record_exception(exc)
                span.set_status_error(type(exc).__name__)
                raise
            finally:
                route_label = _resolve_route_label(scope)
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                span.set_attribute(_ATTR_HTTP_ROUTE, route_label)
                span.set_attribute(_ATTR_HTTP_STATUS_CODE, status_code)
                if not cancelled and status_code >= _INTERNAL_SERVER_ERROR_STATUS:
                    span.set_status_error(f"HTTP {status_code}")
                labels = {
                    _LABEL_METHOD: method,
                    _LABEL_ROUTE: route_label,
                    _LABEL_STATUS_CODE: str(status_code),
                }
                obs.metrics.increment(HTTP_REQUESTS_COUNTER, labels=labels)
                obs.metrics.observe(HTTP_DURATION_HISTOGRAM, elapsed_ms, labels=labels)
