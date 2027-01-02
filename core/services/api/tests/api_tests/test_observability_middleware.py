"""Layer-1 unit tests for HTTP OTLP tracing and low-cardinality RED metrics middleware."""

from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from starlette.types import Message, Receive, Scope, Send

from api._observability_middleware import (
    HTTP_DURATION_HISTOGRAM,
    HTTP_REQUESTS_COUNTER,
    UNMATCHED_ROUTE_LABEL,
    HttpObservabilityMiddleware,
)
from api.main import create_app
from config import RuntimeSettings
from observability import ObservabilityContainer, OtelMetrics, OtelTracer
from observability.adapters.outbound.noop import NoOpLogger


def _build_in_memory_observability() -> tuple[
    ObservabilityContainer,
    InMemorySpanExporter,
    InMemoryMetricReader,
]:
    span_exporter = InMemorySpanExporter()
    metric_reader = InMemoryMetricReader()
    tracer = OtelTracer(
        service_name="integrena-api-test",
        span_processor=SimpleSpanProcessor(span_exporter),
    )
    metrics = OtelMetrics(
        service_name="integrena-api-test",
        metric_reader=metric_reader,
    )
    return (
        ObservabilityContainer(
            tracer=tracer,
            metrics=metrics,
            default_logger=NoOpLogger(),
            service_name="integrena-api-test",
        ),
        span_exporter,
        metric_reader,
    )


def _extract_counter_routes(metric_reader: InMemoryMetricReader) -> set[str]:
    metrics_data = metric_reader.get_metrics_data()
    assert metrics_data is not None
    routes: set[str] = set()
    for rm in metrics_data.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                if metric.name == HTTP_REQUESTS_COUNTER:
                    for dp in metric.data.data_points:
                        if dp.attributes and "route" in dp.attributes:
                            routes.add(str(dp.attributes["route"]))
    return routes


def _extract_metric_names(metric_reader: InMemoryMetricReader) -> set[str]:
    metrics_data = metric_reader.get_metrics_data()
    assert metrics_data is not None
    return {
        metric.name
        for rm in metrics_data.resource_metrics
        for sm in rm.scope_metrics
        for metric in sm.metrics
    }


@pytest.mark.unit
def test_http_observability_records_matched_route_telemetry() -> None:
    obs, span_exporter, metric_reader = _build_in_memory_observability()
    try:
        app = create_app(
            RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""}),
            manifests=(),
            observability=obs,
        )
        with TestClient(app) as client:
            resp = client.get("/healthz")

        assert resp.status_code == 200
        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == "HTTP GET"
        assert resp.headers.get("x-trace-id") == format(spans[0].context.trace_id, "032x")
        assert spans[0].attributes is not None
        assert spans[0].attributes["http.request.method"] == "GET"
        assert spans[0].attributes["http.route"] == "/healthz"
        assert spans[0].attributes["http.response.status_code"] == 200

        metric_names = _extract_metric_names(metric_reader)
        assert HTTP_REQUESTS_COUNTER in metric_names
        assert HTTP_DURATION_HISTOGRAM in metric_names
        assert _extract_counter_routes(metric_reader) == {"/healthz"}
    finally:
        obs.shutdown()


@pytest.mark.unit
def test_http_observability_uses_template_for_parameterized_route() -> None:
    obs, span_exporter, metric_reader = _build_in_memory_observability()
    try:
        app = create_app(
            RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""}),
            manifests=(),
            observability=obs,
        )

        @app.get("/demo-items/{item_id}")
        async def _get_item(item_id: str) -> dict[str, str]:
            return {"item_id": item_id}

        with TestClient(app) as client:
            resp = client.get("/demo-items/secret-uuid-999")

        assert resp.status_code == 200
        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == "HTTP GET"
        assert resp.headers.get("x-trace-id") == format(spans[0].context.trace_id, "032x")
        assert spans[0].attributes is not None
        assert spans[0].attributes["http.route"] == "/demo-items/{item_id}"
        assert _extract_counter_routes(metric_reader) == {"/demo-items/{item_id}"}
    finally:
        obs.shutdown()


@pytest.mark.unit
def test_http_observability_bounds_unmatched_route_cardinality() -> None:
    obs, span_exporter, metric_reader = _build_in_memory_observability()
    try:
        app = create_app(
            RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""}),
            manifests=(),
            observability=obs,
        )
        with TestClient(app) as client:
            resp = client.get("/does-not-exist/random-scanner-path-12345")

        assert resp.status_code == 404
        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].attributes is not None
        assert spans[0].attributes["http.route"] == UNMATCHED_ROUTE_LABEL
        assert spans[0].attributes["http.response.status_code"] == 404
        assert _extract_counter_routes(metric_reader) == {UNMATCHED_ROUTE_LABEL}
    finally:
        obs.shutdown()


@pytest.mark.unit
def test_http_observability_marks_span_error_on_unhandled_exception() -> None:
    obs, span_exporter, _metric_reader = _build_in_memory_observability()
    try:
        app = create_app(
            RuntimeSettings.from_env({"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""}),
            manifests=(),
            observability=obs,
        )

        @app.get("/boom")
        async def _boom() -> dict[str, str]:
            raise RuntimeError("boom")

        with TestClient(app, raise_server_exceptions=False) as client:
            resp = client.get("/boom")

        assert resp.status_code == 500
        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].status.status_code is StatusCode.ERROR
        assert spans[0].attributes is not None
        assert spans[0].attributes["http.response.status_code"] == 500
    finally:
        obs.shutdown()


@pytest.mark.unit
async def test_http_observability_handles_cancelled_request_without_server_error() -> None:
    obs, span_exporter, _metric_reader = _build_in_memory_observability()
    try:
        app = FastAPI()
        app.state.observability = obs

        async def _cancelling_app(scope: Scope, receive: Receive, send: Send) -> None:
            raise asyncio.CancelledError

        middleware = HttpObservabilityMiddleware(_cancelling_app)
        scope: Scope = {"type": "http", "method": "GET", "path": "/stream", "app": app}

        async def _receive() -> Message:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def _send(message: Message) -> None:
            pass

        with pytest.raises(asyncio.CancelledError):
            await middleware(scope, _receive, _send)

        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].status.status_code is not StatusCode.ERROR
        assert spans[0].attributes is not None
        assert spans[0].attributes["http.client_cancelled"] is True
        assert spans[0].attributes["http.response.status_code"] == 499
    finally:
        obs.shutdown()


@pytest.mark.unit
async def test_http_observability_passes_through_non_http_scopes() -> None:
    called = False

    async def _inner(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal called
        called = True

    middleware = HttpObservabilityMiddleware(_inner)

    async def _receive() -> Message:
        return {"type": "lifespan.startup"}

    async def _send(message: Message) -> None:
        pass

    await middleware({"type": "lifespan"}, _receive, _send)
    assert called is True
