"""Outbound observability adapters."""

from observability.adapters.outbound.noop import (
    NoOpLogger,
    NoOpMetrics,
    NoOpSpan,
    NoOpTracer,
)
from observability.adapters.outbound.otel_metrics import OtelMetrics
from observability.adapters.outbound.otel_tracer import OtelSpan, OtelTracer
from observability.adapters.outbound.structlog_logger import (
    StructlogLogger,
    inject_trace_context,
    install_process_exception_hooks,
    scrub_sensitive_fields,
)

__all__ = [
    "NoOpLogger",
    "NoOpMetrics",
    "NoOpSpan",
    "NoOpTracer",
    "OtelMetrics",
    "OtelSpan",
    "OtelTracer",
    "StructlogLogger",
    "inject_trace_context",
    "install_process_exception_hooks",
    "scrub_sensitive_fields",
]
