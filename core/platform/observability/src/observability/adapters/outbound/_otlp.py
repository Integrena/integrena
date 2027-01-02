"""Shared OpenTelemetry OTLP transport configuration helpers."""

from __future__ import annotations

from collections.abc import Mapping

DEFAULT_OTLP_METRIC_EXPORT_INTERVAL_MILLIS = 10_000
DEFAULT_OTLP_SHUTDOWN_TIMEOUT_MILLIS = 5_000

ENV_OTEL_EXPORTER_OTLP_INSECURE = "OTEL_EXPORTER_OTLP_INSECURE"
ENV_OTEL_METRIC_EXPORT_INTERVAL = "OTEL_METRIC_EXPORT_INTERVAL"

_PLAINTEXT_HTTP_SCHEME = "http://"
_TRUTHY_VALUES = frozenset({"1", "true", "yes"})
_FALSY_VALUES = frozenset({"0", "false", "no"})


def is_insecure_otlp_endpoint(
    endpoint: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> bool:
    """Resolve whether an OTLP gRPC endpoint uses plaintext transport.

    Honors explicit ``OTEL_EXPORTER_OTLP_INSECURE`` when present, otherwise infers
    from a normalized ``http://`` scheme prefix.
    """
    if environ is not None:
        raw_override = environ.get(ENV_OTEL_EXPORTER_OTLP_INSECURE)
        if raw_override is not None and raw_override.strip():
            normalized_override = raw_override.strip().lower()
            if normalized_override in _TRUTHY_VALUES:
                return True
            if normalized_override in _FALSY_VALUES:
                return False
            raise ValueError(
                f"Invalid {ENV_OTEL_EXPORTER_OTLP_INSECURE} value: "
                f"{raw_override!r} (expected true/false)"
            )
    return endpoint.strip().lower().startswith(_PLAINTEXT_HTTP_SCHEME)


def resolve_export_interval_millis(
    explicit: int | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> int:
    """Resolve and validate the positive OTLP metric export interval in milliseconds."""
    if explicit is not None:
        if explicit <= 0:
            raise ValueError(f"export_interval_millis must be > 0, got {explicit}")
        return explicit

    if environ is not None:
        raw_interval = environ.get(ENV_OTEL_METRIC_EXPORT_INTERVAL)
        if raw_interval is not None and raw_interval.strip():
            try:
                parsed = int(raw_interval.strip())
            except ValueError as exc:
                raise ValueError(
                    f"Invalid {ENV_OTEL_METRIC_EXPORT_INTERVAL} value: {raw_interval!r}"
                ) from exc
            if parsed <= 0:
                raise ValueError(f"{ENV_OTEL_METRIC_EXPORT_INTERVAL} must be > 0, got {parsed}")
            return parsed

    return DEFAULT_OTLP_METRIC_EXPORT_INTERVAL_MILLIS
