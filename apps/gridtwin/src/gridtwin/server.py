"""Unified local ASGI simulator server mounting all 10 isolated utility components + Control Plane.

Run locally via ``pnpm dev`` (or ``pnpm --filter @integrena/gridtwin-api dev``, default ``http://127.0.0.1:9100``).
Strictly non-production tooling; never imported by production runtime modules.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from config import RuntimeSettings
from gridtwin.chaos import HealthProfile, LoadProfile
from gridtwin.control import (
    ComponentSimulatorRegistry,
    HttpxWebhookTransportAdapter,
    PubSubOutageBusPublisherAdapter,
    SimulatorEmitterSupervisor,
    build_default_utility_suite,
    build_kafka_outage_bus_publisher,
    create_control_plane_app,
)
from gridtwin.control.auth_guard import assert_non_production_environment
from gridtwin.domain.clock import SimulationClock
from gridtwin.domain.ports import FileDropPort
from gridtwin.systems.common.file_drop import LocalDirectoryFileDrop, ObstoreBronzeFileDrop
from gridtwin.systems.common.ports import (
    ExtractionTriggerPort,
    OutageBusPublisherPort,
    WebhookTransportPort,
)
from gridtwin.world import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    FleetScale,
)
from storage.adapters import ObstoreObjectStorage
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


def _resolve_local_bronze_storage() -> ObjectStoragePort | None:
    """Wire ObstoreObjectStorage from RuntimeSettings when local object-store env is configured."""
    if not os.environ.get("INTEGRENA_OBJECT_STORE_ENDPOINT"):
        return None
    try:
        settings = RuntimeSettings.from_env()
        return ObstoreObjectStorage.from_cell_config(
            scheme=settings.object_store_scheme.value,
            endpoint=settings.object_store_endpoint,
            bucket=settings.object_store_bucket,
            access_key=settings.object_store_access_key,
            secret_key=settings.object_store_secret_key,
            allow_http=settings.object_store_allow_http,
            region=settings.object_store_region,
        )
    except ValueError as exc:
        logger.warning(
            "simulator_local_bronze_storage_skipped",
            reason=str(exc),
        )
        return None


def _resolve_local_outage_publisher() -> PubSubOutageBusPublisherAdapter | None:
    """Wire Kafka-backed OutageBusPublisherPort when INTEGRENA_KAFKA_BOOTSTRAP_SERVERS is set."""
    if not os.environ.get("INTEGRENA_KAFKA_BOOTSTRAP_SERVERS"):
        return None
    try:
        settings = RuntimeSettings.from_env()
        return build_kafka_outage_bus_publisher(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id="integrena-gridtwin",
        )
    except ValueError as exc:
        logger.warning(
            "simulator_local_kafka_publisher_skipped",
            reason=str(exc),
        )
        return None


def _is_auto_emit_enabled(explicit: bool | None) -> bool:
    if explicit is not None:
        return explicit
    return os.environ.get("GRIDTWIN_AUTO_TICK", "").strip().lower() in ("1", "true", "yes")


def _resolve_checkpoint_path(explicit: Path | None) -> Path | None:
    if explicit is not None:
        return explicit
    raw = os.environ.get("GRIDTWIN_STATE_PATH", "").strip()
    return Path(raw) if raw else None


def _resolve_file_drop(
    explicit: FileDropPort | None,
    bronze_storage: ObjectStoragePort | None,
) -> FileDropPort | None:
    if explicit is not None:
        return explicit
    sftp_dir = os.environ.get("GRIDTWIN_SFTP_DROP_DIR", "").strip()
    if sftp_dir:
        return LocalDirectoryFileDrop(Path(sftp_dir))
    if bronze_storage is not None:
        return ObstoreBronzeFileDrop(bronze_storage)
    return None


def create_gridtwin_app(
    *,
    scale: FleetScale = DEFAULT_LOCAL_SIMULATOR_SCALE,
    seed: int = DEFAULT_LOCAL_SIMULATOR_SEED,
    bronze_storage: ObjectStoragePort | None = None,
    file_drop: FileDropPort | None = None,
    claim_storage: ObjectStoragePort | None = None,
    outage_publisher: OutageBusPublisherPort | None = None,
    webhook_transport: WebhookTransportPort | None = None,
    extraction_trigger: ExtractionTriggerPort | None = None,
    require_cis_auth: bool = False,
    initial_load: LoadProfile = LoadProfile.NORMAL,
    initial_health: HealthProfile = HealthProfile.HEALTHY,
    auto_emit: bool | None = None,
    clock: SimulationClock | None = None,
    admin_token: str | None = None,
    checkpoint_path: Path | None = None,
) -> FastAPI:
    """Build and mount all 10 isolated utility system facades plus the GridTwin Control Plane."""
    assert_non_production_environment()
    resolved_bronze = (
        bronze_storage if bronze_storage is not None else _resolve_local_bronze_storage()
    )
    resolved_file_drop = _resolve_file_drop(file_drop, resolved_bronze)
    resolved_checkpoint = _resolve_checkpoint_path(checkpoint_path)
    owned_kafka_adapter: PubSubOutageBusPublisherAdapter | None = None
    resolved_outage_pub = outage_publisher
    if resolved_outage_pub is None:
        owned_kafka_adapter = _resolve_local_outage_publisher()
        resolved_outage_pub = owned_kafka_adapter

    owned_httpx_transport: HttpxWebhookTransportAdapter | None = None
    resolved_webhooks: WebhookTransportPort
    if webhook_transport is not None:
        resolved_webhooks = webhook_transport
    else:
        owned_httpx_transport = HttpxWebhookTransportAdapter()
        resolved_webhooks = owned_httpx_transport

    registry: ComponentSimulatorRegistry = build_default_utility_suite(
        scale=scale,
        seed=seed,
        bronze_storage=resolved_bronze,
        file_drop=resolved_file_drop,
        claim_storage=claim_storage or resolved_bronze,
        outage_publisher=resolved_outage_pub,
        webhook_transport=resolved_webhooks,
        extraction_trigger=extraction_trigger,
        require_cis_auth=require_cis_auth,
        initial_load=initial_load,
        initial_health=initial_health,
        clock=clock,
        checkpoint_path=resolved_checkpoint,
    )
    supervisor = SimulatorEmitterSupervisor(registry)
    run_supervisor = _is_auto_emit_enabled(auto_emit)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            if owned_kafka_adapter is not None:
                await owned_kafka_adapter.start()
            if run_supervisor:
                await supervisor.start()
            yield
        finally:
            if supervisor.is_running:
                await supervisor.stop()
            if owned_kafka_adapter is not None:
                await owned_kafka_adapter.close()
            if owned_httpx_transport is not None:
                await owned_httpx_transport.aclose()

    app = FastAPI(
        title="GridTwin Virtual Utility",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.state.simulator_registry = registry
    app.state.simulator_supervisor = supervisor

    @app.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse(
            {
                "status": "ok",
                "systems": list(registry.component_ids()),
                "mounts": {
                    entry.component.component_id: entry.component.mount_path
                    for entry in registry.entries()
                },
                "control_plane": "/twin",
            }
        )

    for entry in registry.entries():
        app.mount(entry.component.mount_path, entry.app)

    app.mount("/twin", create_control_plane_app(registry, admin_token=admin_token))
    return app
