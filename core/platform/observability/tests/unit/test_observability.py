"""Unit tests for ported Hexagonal observability ports, OTel adapters, and secret scrubbing."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from observability import (
    SERVICE_STARTUP_METRIC,
    SERVICE_STARTUP_SPAN,
    MetricsPort,
    NoOpLogger,
    NoOpMetrics,
    NoOpSpan,
    NoOpTracer,
    ObservabilityContainer,
    OtelMetrics,
    OtelTracer,
    SpanPort,
    StructlogLogger,
    TracerPort,
    inject_trace_context,
    scrub_sensitive_fields,
)
from observability.adapters.outbound._otlp import (
    DEFAULT_OTLP_METRIC_EXPORT_INTERVAL_MILLIS,
    is_insecure_otlp_endpoint,
    resolve_export_interval_millis,
)


def test_noop_adapters_execute_cleanly() -> None:
    tracer = NoOpTracer()
    with tracer.start_span("test.op") as span:
        span.set_attribute("meter_serial", "MTR-1")
        span.record_exception(ValueError("boom"))
        span.set_status_error("failed")
    metrics = NoOpMetrics()
    metrics.increment("batches_total", 1.0, {"vendor": "zonos"})
    metrics.observe("batch_seconds", 0.25, {"vendor": "zonos"})
    logger = NoOpLogger().bind(utility_id="acme")
    logger.debug("d")
    logger.info("i")
    logger.warning("w")
    logger.error("e")
    logger.exception("ex")


def test_otel_tracer_records_span_attributes() -> None:
    exporter = InMemorySpanExporter()
    tracer = OtelTracer(
        service_name="integrena-test",
        span_processor=SimpleSpanProcessor(exporter),
    )
    assert tracer.trace_provider is not None
    with tracer.start_span("ami.parse_batch") as span:
        span.set_attribute("batch_id", "ig_bat_01")
        span.record_exception(RuntimeError("parse_err"))
        span.set_status_error("bad row")

    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].name == "ami.parse_batch"
    assert finished[0].attributes is not None
    assert finished[0].attributes["batch_id"] == "ig_bat_01"


def test_otel_metrics_records_counter_histogram_instruments() -> None:
    reader = InMemoryMetricReader()
    metrics = OtelMetrics(service_name="integrena-test", metric_reader=reader)
    assert metrics.meter_provider is not None
    metrics.increment("ami_rows_total", 100.0, {"vendor": "zonos"})
    metrics.increment("ami_rows_total", 50.0, {"vendor": "zonos"})
    metrics.observe("ami_batch_duration_s", 0.42, {"vendor": "zonos"})

    data = reader.get_metrics_data()
    assert data is not None
    metric_names = {
        m.name for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics
    }
    assert "ami_rows_total" in metric_names
    assert "ami_batch_duration_s" in metric_names


def test_structlog_logger_scrubs_nested_secrets() -> None:
    payload: dict[str, object] = {
        "event": "db_connect",
        "utility_id": "acme",
        "database_url": "postgresql://u:secret@pg/db",
        "nested": {"client_secret": "s3cr3t", "hes": "itron"},
    }
    scrubbed = scrub_sensitive_fields(None, "info", payload)
    assert scrubbed["database_url"] == "[REDACTED]"
    assert scrubbed["nested"] == {"client_secret": "[REDACTED]", "hes": "itron"}

    logger = StructlogLogger(name="test", log_level="DEBUG", service_name="api")
    bound = logger.bind(batch_id="ig_bat_01")
    bound.debug("dbg")
    bound.info("ok")
    bound.warning("warn")
    bound.error("err")


def test_observability_container_supports_di_factories() -> None:
    noop_container = ObservabilityContainer.noop()
    assert isinstance(noop_container.tracer, NoOpTracer)
    assert isinstance(noop_container.metrics, NoOpMetrics)
    assert isinstance(noop_container.logger("ami"), NoOpLogger)

    env_container = ObservabilityContainer.from_env(
        "api",
        environ={"INTEGRENA_LOG_LEVEL": "INFO"},
    )
    assert isinstance(env_container.tracer, OtelTracer)
    assert isinstance(env_container.metrics, OtelMetrics)
    assert isinstance(env_container.logger("api"), StructlogLogger)
    assert env_container.service_name == "api"
    env_container.shutdown()
    noop_container.shutdown()


@pytest.mark.unit
def test_from_env_respects_otel_service_name_override() -> None:
    container = ObservabilityContainer.from_env(
        "integrena-api",
        environ={"OTEL_SERVICE_NAME": "custom-utility-api"},
    )
    try:
        assert container.service_name == "custom-utility-api"
    finally:
        container.shutdown()


@pytest.mark.unit
def test_record_service_startup_emits_uniform_telemetry() -> None:
    exporter = InMemorySpanExporter()
    reader = InMemoryMetricReader()
    container = ObservabilityContainer(
        tracer=OtelTracer(
            service_name="integrena-api",
            span_processor=SimpleSpanProcessor(exporter),
        ),
        metrics=OtelMetrics(
            service_name="integrena-api",
            metric_reader=reader,
        ),
        default_logger=NoOpLogger(),
        service_name="integrena-api",
    )
    try:
        container.record_service_startup(role="api", env="local")
        spans = exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == SERVICE_STARTUP_SPAN
        assert spans[0].attributes is not None
        assert spans[0].attributes["service.name"] == "integrena-api"
        assert spans[0].attributes["service.role"] == "api"
        assert spans[0].attributes["deployment.environment"] == "local"

        data = reader.get_metrics_data()
        assert data is not None
        metric_names = {
            m.name for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics
        }
        assert SERVICE_STARTUP_METRIC in metric_names
    finally:
        container.shutdown()


class _FailingShutdownTracer(TracerPort):
    @contextmanager
    def start_span(self, name: str) -> Generator[SpanPort]:
        yield NoOpSpan()

    def shutdown(self) -> None:
        raise RuntimeError("tracer_flush_failed")


class _TrackingMetrics(MetricsPort):
    def __init__(self) -> None:
        self.shutdown_called = False

    def increment(
        self, name: str, value: float = 1.0, labels: dict[str, str] | None = None
    ) -> None:
        pass

    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        pass

    def shutdown(self) -> None:
        self.shutdown_called = True


@pytest.mark.unit
def test_container_shutdown_closes_metrics_even_when_tracer_fails() -> None:
    metrics = _TrackingMetrics()
    container = ObservabilityContainer(
        tracer=_FailingShutdownTracer(),
        metrics=metrics,
        default_logger=NoOpLogger(),
    )
    with pytest.raises(RuntimeError, match="tracer_flush_failed"):
        container.shutdown()
    assert metrics.shutdown_called is True


@pytest.mark.unit
@pytest.mark.parametrize(
    ("endpoint", "environ", "expected"),
    [
        ("http://localhost:4317", None, True),
        ("  HTTP://otel-collector:4317  ", None, True),
        ("https://otel.example.com:4317", None, False),
        ("otel-collector:4317", {"OTEL_EXPORTER_OTLP_INSECURE": "true"}, True),
        ("http://localhost:4317", {"OTEL_EXPORTER_OTLP_INSECURE": "false"}, False),
    ],
)
def test_is_insecure_otlp_endpoint_resolution(
    endpoint: str,
    environ: dict[str, str] | None,
    expected: bool,
) -> None:
    assert is_insecure_otlp_endpoint(endpoint, environ=environ) is expected


@pytest.mark.unit
def test_resolve_export_interval_millis_validates_bounds() -> None:
    assert resolve_export_interval_millis(None) == DEFAULT_OTLP_METRIC_EXPORT_INTERVAL_MILLIS
    assert (
        resolve_export_interval_millis(None, environ={"OTEL_METRIC_EXPORT_INTERVAL": "2500"})
        == 2500
    )
    with pytest.raises(ValueError, match="export_interval_millis"):
        OtelMetrics(service_name="integrena-test", export_interval_millis=0)
    with pytest.raises(ValueError, match="OTEL_METRIC_EXPORT_INTERVAL"):
        resolve_export_interval_millis(None, environ={"OTEL_METRIC_EXPORT_INTERVAL": "-5"})


@pytest.mark.unit
def test_inject_trace_context_attaches_active_otel_span_ids() -> None:
    exporter = InMemorySpanExporter()
    tracer = OtelTracer(
        service_name="integrena-test",
        span_processor=SimpleSpanProcessor(exporter),
    )
    try:
        with tracer.start_span("trace.correlate") as span:
            event_dict: dict[str, object] = {"event": "meter_ingested"}
            enriched = inject_trace_context(None, "info", event_dict)
            trace_id_hex = span.trace_id_hex()
            assert trace_id_hex is not None
            assert enriched["trace_id"] == trace_id_hex
            assert isinstance(enriched["span_id"], str)
            assert len(enriched["span_id"]) == 16

        finished = exporter.get_finished_spans()
        assert len(finished) == 1
        assert format(finished[0].context.trace_id, "032x") == trace_id_hex
    finally:
        tracer.shutdown()


@pytest.mark.unit
def test_inject_trace_context_omits_ids_without_active_span() -> None:
    event_dict: dict[str, object] = {"event": "background_heartbeat"}
    enriched = inject_trace_context(None, "info", event_dict)
    assert "trace_id" not in enriched
    assert "span_id" not in enriched
