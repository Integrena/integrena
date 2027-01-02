"""Unified standalone ASGI server mounting all 10 isolated utility systems + Control Plane.

Run standalone via ``pnpm run gridtwin`` (or ``pnpm run gridtwin:api``, default
``http://127.0.0.1:9100``). Reads exclusively ``GRIDTWIN_*`` configuration with zero
external dependencies required by default; never imported by production runtime modules.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from gridtwin.chaos import HealthProfile, LoadProfile
from gridtwin.control import (
    ComponentSimulatorRegistry,
    GridTwinSettings,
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
from gridtwin.world import FleetScale
from security import scrub_string_value
from storage.adapters import ObstoreObjectStorage
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


def _resolve_bronze_storage(settings: GridTwinSettings) -> ObjectStoragePort | None:
    """Wire ObstoreObjectStorage when GRIDTWIN_OBJECT_STORE_ENDPOINT is explicitly configured."""
    if not settings.object_store_endpoint:
        return None
    try:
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
        logger.error(
            "gridtwin_bronze_storage_config_invalid",
            reason=scrub_string_value(str(exc)),
        )
        raise


def _resolve_outage_publisher(
    settings: GridTwinSettings,
) -> PubSubOutageBusPublisherAdapter | None:
    """Wire Kafka-backed OutageBusPublisherPort when GRIDTWIN_KAFKA_BOOTSTRAP_SERVERS is set."""
    if not settings.kafka_bootstrap_servers:
        return None
    try:
        return build_kafka_outage_bus_publisher(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id=settings.kafka_client_id,
        )
    except ValueError as exc:
        logger.error(
            "gridtwin_kafka_publisher_config_invalid",
            reason=scrub_string_value(str(exc)),
        )
        raise


def _resolve_file_drop(
    explicit: FileDropPort | None,
    settings: GridTwinSettings,
    bronze_storage: ObjectStoragePort | None,
) -> FileDropPort | None:
    if explicit is not None:
        return explicit
    if settings.sftp_drop_dir is not None:
        return LocalDirectoryFileDrop(settings.sftp_drop_dir)
    if bronze_storage is not None:
        return ObstoreBronzeFileDrop(bronze_storage)
    return None


def create_gridtwin_app(
    *,
    settings: GridTwinSettings | None = None,
    scale: FleetScale | None = None,
    seed: int | None = None,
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
    resolved_settings = settings if settings is not None else GridTwinSettings.from_env()
    assert_non_production_environment({"GRIDTWIN_ENV": resolved_settings.env})
    resolved_scale = scale if scale is not None else resolved_settings.scale
    resolved_seed = seed if seed is not None else resolved_settings.seed
    resolved_bronze = (
        bronze_storage if bronze_storage is not None else _resolve_bronze_storage(resolved_settings)
    )
    resolved_file_drop = _resolve_file_drop(file_drop, resolved_settings, resolved_bronze)
    resolved_checkpoint = (
        checkpoint_path if checkpoint_path is not None else resolved_settings.state_path
    )
    owned_kafka_adapter: PubSubOutageBusPublisherAdapter | None = None
    resolved_outage_pub = outage_publisher
    if resolved_outage_pub is None:
        owned_kafka_adapter = _resolve_outage_publisher(resolved_settings)
        resolved_outage_pub = owned_kafka_adapter

    owned_httpx_transport: HttpxWebhookTransportAdapter | None = None
    resolved_webhooks: WebhookTransportPort
    if webhook_transport is not None:
        resolved_webhooks = webhook_transport
    else:
        owned_httpx_transport = HttpxWebhookTransportAdapter()
        resolved_webhooks = owned_httpx_transport

    registry: ComponentSimulatorRegistry = build_default_utility_suite(
        scale=resolved_scale,
        seed=resolved_seed,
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
        id_namespace=uuid.uuid4().hex[:8].upper(),
    )
    supervisor = SimulatorEmitterSupervisor(registry)
    run_supervisor = auto_emit if auto_emit is not None else resolved_settings.auto_tick
    resolved_admin_token = admin_token if admin_token is not None else resolved_settings.admin_token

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
    app.state.gridtwin_settings = resolved_settings
    app.state.kafka_configured = owned_kafka_adapter is not None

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
                "integrations": {
                    "kafka": owned_kafka_adapter is not None,
                    "object_store": resolved_bronze is not None,
                    "sftp_drop": resolved_settings.sftp_drop_dir is not None,
                },
            }
        )

    for entry in registry.entries():
        app.mount(entry.component.mount_path, entry.app)

    app.mount(
        "/twin",
        create_control_plane_app(registry, admin_token=resolved_admin_token),
    )
    return app
