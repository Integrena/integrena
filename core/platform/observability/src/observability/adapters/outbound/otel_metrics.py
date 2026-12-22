"""OpenTelemetry Metrics Adapter — implements MetricsPort using the OTel SDK."""

from __future__ import annotations

from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.metrics import Counter, Histogram
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, PeriodicExportingMetricReader
from opentelemetry.sdk.resources import SERVICE_NAME, Resource

from observability.adapters.outbound._otlp import (
    DEFAULT_OTLP_METRIC_EXPORT_INTERVAL_MILLIS,
    DEFAULT_OTLP_SHUTDOWN_TIMEOUT_MILLIS,
    is_insecure_otlp_endpoint,
    resolve_export_interval_millis,
)
from observability.ports.outbound.metrics_port import MetricsPort


class OtelMetrics(MetricsPort):
    """OpenTelemetry implementation of MetricsPort with cached counter and histogram instruments."""

    def __init__(
        self,
        service_name: str,
        otlp_endpoint: str | None = None,
        metric_reader: PeriodicExportingMetricReader | InMemoryMetricReader | None = None,
        export_interval_millis: int = DEFAULT_OTLP_METRIC_EXPORT_INTERVAL_MILLIS,
        insecure: bool | None = None,
        shutdown_timeout_millis: int = DEFAULT_OTLP_SHUTDOWN_TIMEOUT_MILLIS,
    ) -> None:
        validated_interval = resolve_export_interval_millis(export_interval_millis)
        if shutdown_timeout_millis <= 0:
            raise ValueError(f"shutdown_timeout_millis must be > 0, got {shutdown_timeout_millis}")
        self._service_name = service_name
        self._shutdown_timeout_millis = shutdown_timeout_millis
        resource = Resource(attributes={SERVICE_NAME: service_name})

        if metric_reader is not None:
            self._meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
        elif otlp_endpoint:
            use_insecure = (
                is_insecure_otlp_endpoint(otlp_endpoint) if insecure is None else insecure
            )
            exporter = OTLPMetricExporter(
                endpoint=otlp_endpoint.strip(),
                insecure=use_insecure,
            )
            reader = PeriodicExportingMetricReader(
                exporter,
                export_interval_millis=validated_interval,
            )
            self._meter_provider = MeterProvider(resource=resource, metric_readers=[reader])
        else:
            self._meter_provider = MeterProvider(resource=resource)

        self._meter = self._meter_provider.get_meter(service_name)
        self._counters: dict[str, Counter] = {}
        self._histograms: dict[str, Histogram] = {}

    @property
    def meter_provider(self) -> MeterProvider:
        return self._meter_provider

    def _get_or_create_counter(self, name: str) -> Counter:
        if name not in self._counters:
            self._counters[name] = self._meter.create_counter(
                name=name,
                description=f"Counter metric: {name}",
            )
        return self._counters[name]

    def _get_or_create_histogram(self, name: str) -> Histogram:
        if name not in self._histograms:
            self._histograms[name] = self._meter.create_histogram(
                name=name,
                description=f"Histogram metric: {name}",
            )
        return self._histograms[name]

    def increment(
        self, name: str, value: float = 1.0, labels: dict[str, str] | None = None
    ) -> None:
        counter = self._get_or_create_counter(name)
        counter.add(value, attributes=labels or {})

    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        histogram = self._get_or_create_histogram(name)
        histogram.record(value, attributes=labels or {})

    def shutdown(self) -> None:
        self._meter_provider.shutdown(timeout_millis=self._shutdown_timeout_millis)
