"""Immutable DI ObservabilityContainer — zero static mutable singletons."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

from observability.adapters.outbound._otlp import (
    is_insecure_otlp_endpoint,
    resolve_export_interval_millis,
)
from observability.adapters.outbound.noop import (
    NoOpLogger,
    NoOpMetrics,
    NoOpTracer,
)
from observability.adapters.outbound.otel_metrics import OtelMetrics
from observability.adapters.outbound.otel_tracer import OtelTracer
from observability.adapters.outbound.structlog_logger import StructlogLogger
from observability.ports.outbound.logger_port import LoggerPort
from observability.ports.outbound.metrics_port import MetricsPort
from observability.ports.outbound.tracer_port import TracerPort

SERVICE_STARTUP_SPAN = "service.startup"
SERVICE_STARTUP_METRIC = "integrena_service_startup_total"

_ENV_OTEL_SERVICE_NAME = "OTEL_SERVICE_NAME"
_ENV_OTEL_EXPORTER_OTLP_ENDPOINT = "OTEL_EXPORTER_OTLP_ENDPOINT"
_ENV_OTLP_ENDPOINT_FALLBACK = "OTLP_ENDPOINT"
_ENV_INTEGRENA_LOG_LEVEL = "INTEGRENA_LOG_LEVEL"
_ENV_LOG_LEVEL_FALLBACK = "LOG_LEVEL"
_DEFAULT_LOG_LEVEL = "INFO"

_ATTR_SERVICE_NAME = "service.name"
_ATTR_SERVICE_ROLE = "service.role"
_ATTR_DEPLOYMENT_ENVIRONMENT = "deployment.environment"

_LABEL_SERVICE = "service"
_LABEL_ROLE = "role"
_LABEL_ENV = "env"


@dataclass(frozen=True)
class ObservabilityContainer:
    """Immutable Dependency Injection bundle holding TracerPort, MetricsPort, and LoggerPort."""

    tracer: TracerPort
    metrics: MetricsPort
    default_logger: LoggerPort
    service_name: str = ""

    @classmethod
    def noop(cls) -> ObservabilityContainer:
        return cls(
            tracer=NoOpTracer(),
            metrics=NoOpMetrics(),
            default_logger=NoOpLogger(),
        )

    @classmethod
    def from_env(
        cls,
        service_name: str,
        environ: Mapping[str, str] | None = None,
    ) -> ObservabilityContainer:
        env = os.environ if environ is None else environ
        resolved_service_name = (env.get(_ENV_OTEL_SERVICE_NAME) or "").strip() or service_name
        raw_endpoint = env.get(_ENV_OTEL_EXPORTER_OTLP_ENDPOINT) or env.get(
            _ENV_OTLP_ENDPOINT_FALLBACK
        )
        otlp_endpoint = raw_endpoint.strip() if raw_endpoint and raw_endpoint.strip() else None
        insecure = (
            is_insecure_otlp_endpoint(otlp_endpoint, environ=env)
            if otlp_endpoint is not None
            else None
        )
        export_interval_millis = resolve_export_interval_millis(None, environ=env)
        log_level = (
            env.get(_ENV_INTEGRENA_LOG_LEVEL)
            or env.get(_ENV_LOG_LEVEL_FALLBACK)
            or _DEFAULT_LOG_LEVEL
        )
        return cls(
            tracer=OtelTracer(
                service_name=resolved_service_name,
                otlp_endpoint=otlp_endpoint,
                insecure=insecure,
            ),
            metrics=OtelMetrics(
                service_name=resolved_service_name,
                otlp_endpoint=otlp_endpoint,
                export_interval_millis=export_interval_millis,
                insecure=insecure,
            ),
            default_logger=StructlogLogger(
                name=resolved_service_name,
                log_level=log_level,
                service_name=resolved_service_name,
            ),
            service_name=resolved_service_name,
        )

    def logger(self, name: str = "") -> LoggerPort:
        return self.default_logger.bind(logger=name) if name else self.default_logger

    def record_service_startup(self, *, role: str, env: str) -> None:
        """Emit a uniform startup span and counter across API and Worker services."""
        service = self.service_name or role
        with self.tracer.start_span(SERVICE_STARTUP_SPAN) as span:
            span.set_attribute(_ATTR_SERVICE_NAME, service)
            span.set_attribute(_ATTR_SERVICE_ROLE, role)
            span.set_attribute(_ATTR_DEPLOYMENT_ENVIRONMENT, env)
            self.metrics.increment(
                SERVICE_STARTUP_METRIC,
                labels={
                    _LABEL_SERVICE: service,
                    _LABEL_ROLE: role,
                    _LABEL_ENV: env,
                },
            )

    def shutdown(self) -> None:
        """Flush and close both tracer and metrics exporters independently."""
        try:
            self.tracer.shutdown()
        finally:
            self.metrics.shutdown()
