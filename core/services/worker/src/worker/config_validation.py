"""Worker startup config validation and Temporal/mTLS connection configuration builders."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from pathlib import Path

from config import RuntimeSettings
from http_client import resolve_mtls_config_from_dir
from runtime import load_module_manifests
from runtime.worker import WorkerModuleSpec, resolve_worker_modules
from temporal import TemporalConnectionConfig, TemporalTlsConfig
from worker.declarative_wiring import validate_generic_manifest_egress_json
from worker.pubsub_auth import build_kafka_security_config


def resolve_mtls_dir(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    """Resolve optional worker mTLS directory override from ``environ`` or ``settings``."""
    if environ is not None:
        raw = environ.get("INTEGRENA_MTLS_DIR", "").strip()
        return Path(raw) if raw else None
    return settings.mtls_dir


def build_temporal_connection_config(
    settings: RuntimeSettings,
    *,
    identity: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> TemporalConnectionConfig:
    """Build a centralized platform/temporal connection config with optional TLS/mTLS."""
    env_map = os.environ if environ is None else environ
    ca_cert = env_map.get("INTEGRENA_TEMPORAL_TLS_CA_CERT", "").strip() or None
    client_cert = env_map.get("INTEGRENA_TEMPORAL_TLS_CLIENT_CERT", "").strip() or None
    client_key = env_map.get("INTEGRENA_TEMPORAL_TLS_CLIENT_KEY", "").strip() or None
    domain = env_map.get("INTEGRENA_TEMPORAL_TLS_DOMAIN", "").strip() or None
    tls_cfg = (
        TemporalTlsConfig(
            ca_cert_path=ca_cert,
            client_cert_path=client_cert,
            client_key_path=client_key,
            domain=domain,
        )
        if any((ca_cert, client_cert, client_key, domain))
        else None
    )
    return TemporalConnectionConfig(
        target_host=settings.temporal_address,
        namespace=settings.temporal_namespace,
        tls=tls_cfg,
        identity=identity,
    )


def resolve_connectors_manifest_path(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    """Resolve optional connectors manifest path override from ``environ`` or ``settings``."""
    if environ is not None:
        raw = environ.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
        return Path(raw) if raw else None
    return settings.connectors_manifest_path


def require_stream_kafka_bootstrap_servers(settings: RuntimeSettings) -> str:
    """Fail fast when stream mode runs on a batch-only cell without Kafka configured."""
    bootstrap_servers = settings.kafka_bootstrap_servers.strip()
    if not bootstrap_servers:
        raise ValueError(
            "Stream worker requires INTEGRENA_KAFKA_BOOTSTRAP_SERVERS to be configured "
            "(batch-only cells do not run stream workers)."
        )
    return bootstrap_servers


def validate_worker_startup_config(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
    worker_modules: Sequence[WorkerModuleSpec] | None = None,
) -> None:
    """Validate mTLS bundle, Temporal TLS, Kafka security, RuntimeSettings, and enabled modules."""
    resolve_mtls_config_from_dir(resolve_mtls_dir(settings, environ))
    manifest_path = resolve_connectors_manifest_path(settings, environ)
    if manifest_path is not None:
        validate_generic_manifest_egress_json(manifest_path)
    build_temporal_connection_config(settings, environ=environ)
    if settings.kafka_bootstrap_servers.strip():
        build_kafka_security_config(settings, environ=environ)
    if not settings.object_store_bucket.strip():
        raise ValueError("RuntimeSettings.object_store_bucket must be non-empty.")
    resolved_modules = (
        tuple(worker_modules)
        if worker_modules is not None
        else resolve_worker_modules(load_module_manifests(settings.enabled_modules))
    )
    for mod_spec in resolved_modules:
        if mod_spec.validate_startup_config is not None:
            mod_spec.validate_startup_config(settings, environ)


def validate_stream_worker_startup_config(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
    worker_modules: Sequence[WorkerModuleSpec] | None = None,
) -> str:
    """Validate stream worker startup settings and require configured Kafka bootstrap servers."""
    bootstrap_servers = require_stream_kafka_bootstrap_servers(settings)
    validate_worker_startup_config(
        settings,
        environ=environ,
        worker_modules=worker_modules,
    )
    return bootstrap_servers


__all__ = [
    "build_temporal_connection_config",
    "require_stream_kafka_bootstrap_servers",
    "resolve_mtls_dir",
    "validate_stream_worker_startup_config",
    "validate_worker_startup_config",
]
