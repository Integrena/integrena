"""Hexagonal OpenTelemetry & structlog observability stack."""

from observability.adapters.outbound import (
    NoOpLogger,
    NoOpMetrics,
    NoOpSpan,
    NoOpTracer,
    OtelMetrics,
    OtelSpan,
    OtelTracer,
    StructlogLogger,
    inject_trace_context,
    install_process_exception_hooks,
    scrub_sensitive_fields,
)
from observability.ports.outbound import (
    LoggerPort,
    MetricsPort,
    SpanPort,
    TracerPort,
)
from observability.provider import (
    SERVICE_STARTUP_METRIC,
    SERVICE_STARTUP_SPAN,
    ObservabilityContainer,
)

__all__ = [
    "SERVICE_STARTUP_METRIC",
    "SERVICE_STARTUP_SPAN",
    "LoggerPort",
    "MetricsPort",
    "NoOpLogger",
    "NoOpMetrics",
    "NoOpSpan",
    "NoOpTracer",
    "ObservabilityContainer",
    "OtelMetrics",
    "OtelSpan",
    "OtelTracer",
    "SpanPort",
    "StructlogLogger",
    "TracerPort",
    "inject_trace_context",
    "install_process_exception_hooks",
    "scrub_sensitive_fields",
]
