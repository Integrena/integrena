"""Lightweight FastAPI test app mounting Energy API module routers (zero core/services/api imports)."""

from __future__ import annotations

from datetime import UTC, datetime

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy.exc import SQLAlchemyError

from config import RuntimeSettings
from connections import ConnectionRepositoryPort
from database import DatabaseError
from energy.data.lakehouse.interval_reader import IntervalReadingEntityReader
from energy.data.lakehouse.quarantine_query import ParquetQuarantineQueryAdapter
from energy.data.read_models import (
    EnergyOpsStorePort,
    EnergyTemporalOpsPort,
    LiveExtractionProgressDto,
    QuarantineQueryPort,
)
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.data.read_models.health_overview import EnergyHealthOverviewProvider
from energy.data.read_models.lineage_search import EnergyLineageSearchProvider
from energy.data.read_models.record_lineage import EnergyRecordLineageResolver
from energy.domain.catalog import (
    ENERGY_DELIVERY_WORKFLOW_ID_RULES,
    ENERGY_WORKFLOW_PRESENTATION_RULES,
)
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.models import (
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    EnergyEntity,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ProfileReadRepositoryPort,
)
from energy.domain.orphan_rules import ENERGY_ORPHAN_CHECK_RULES
from energy.domain.vee.ports import SilverReadingsQueryPort
from energy.manifest import build_module
from http_api import (
    ApiHostServices,
    ApiModuleExtensions,
    AuthzRuntimePort,
    IngressTemporalDispatcherPort,
    PlatformEntityCatalogService,
    PlatformOpsStorePort,
    RuleBasedDeliveryWorkflowIdResolver,
    RuleBasedWorkflowPresentationResolver,
)
from http_api.routers import MODULE_EXTENSION_ROUTERS
from policies.ports import PolicyRepositoryPort
from runtime.api import compose_api_module_catalog, resolve_api_modules
from storage import ObjectStoragePort

from ._cockpit_fixture_helpers import build_cockpit_sample_data, make_quarantine_parquet_bytes
from ._energy_adapters import (
    InMemoryDeviceCommandRepo,
    InMemoryDisconnectPolicyRepo,
    StubIngressDispatcher,
)
from ._energy_store import InMemoryEnergyOpsStore
from ._energy_temporal_fakes import FakeEnergyTemporalOps
from ._entity_store_fake import InMemoryEnergyGenericEntityStore
from ._oidc_harness import OidcTestHarness
from ._platform_fakes import FakeObjectStorage, InMemoryPlatformOpsStore

type EnergyCockpitEnv = tuple[
    TestClient,
    OidcTestHarness,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    FakeEnergyTemporalOps,
]


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(SQLAlchemyError)
    async def _handle_sqlalchemy_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        _ = (request, exc)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database is temporarily unavailable.",
                    "remediation_hint": "Verify PostgreSQL connectivity and connection pool health.",
                }
            },
        )

    @app.exception_handler(DatabaseError)
    async def _handle_database_error(request: Request, exc: DatabaseError) -> JSONResponse:
        _ = (request, exc)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database encountered an error.",
                    "remediation_hint": "Verify PostgreSQL connectivity and query health.",
                }
            },
        )

    @app.exception_handler(TimeoutError)
    async def _handle_timeout_error(request: Request, exc: TimeoutError) -> JSONResponse:
        _ = (request, exc)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "UPSTREAM_TIMEOUT",
                    "message": "Operational backend timed out while serving the request.",
                    "remediation_hint": "Retry the request or inspect backend latency.",
                }
            },
        )


def build_energy_test_app(
    *,
    authz_runtime: AuthzRuntimePort | None,
    energy_ops_store: EnergyOpsStorePort | None = None,
    platform_ops_store: PlatformOpsStorePort | None = None,
    object_storage: ObjectStoragePort | None = None,
    quarantine_query: QuarantineQueryPort | None = None,
    silver_query: SilverReadingsQueryPort | None = None,
    temporal_ops: EnergyTemporalOpsPort | None = None,
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None,
    connection_repo: ConnectionRepositoryPort | None = None,
    disconnect_policy_repo: DisconnectPolicyRepositoryPort | None = None,
    device_command_repo: DeviceCommandRepositoryPort | None = None,
    obis_catalog_repo: ObisCatalogRepositoryPort | None = None,
    obis_catalog_provider: ObisCatalogProviderPort | None = None,
    profile_read_repo: ProfileReadRepositoryPort | None = None,
    policy_repo: PolicyRepositoryPort | None = None,
    settings: RuntimeSettings | None = None,
) -> FastAPI:
    """Mount Energy API module routers onto a standalone FastAPI instance."""
    manifest = build_module()
    api_mod = resolve_api_modules((manifest,))[0]
    state = EnergyApiState(
        ops_store=energy_ops_store,
        object_storage=object_storage,
        quarantine_query=quarantine_query,
        silver_query=silver_query,
        temporal_ops=temporal_ops,
        ingress_dispatcher=ingress_dispatcher,
        connection_repo=connection_repo,
        disconnect_policy_repo=disconnect_policy_repo,
        device_command_repo=device_command_repo,
        obis_catalog_repo=obis_catalog_repo,
        obis_catalog_provider=obis_catalog_provider,
        profile_read_repo=profile_read_repo,
        policy_repo=policy_repo,
    )
    delivery_resolver = RuleBasedDeliveryWorkflowIdResolver(ENERGY_DELIVERY_WORKFLOW_ID_RULES)
    entity_catalog_provider = (
        PlatformEntityCatalogService(
            specs=ENERGY_ENTITY_TABLE_SPECS,
            orphan_rules=ENERGY_ORPHAN_CHECK_RULES,
            entity_store=InMemoryEnergyGenericEntityStore(energy_ops_store),
            audit_store=platform_ops_store,
            connection_repo=connection_repo,
            custom_readers={
                EnergyEntity.INTERVAL_READINGS.explorer_key: IntervalReadingEntityReader(
                    ops_store=energy_ops_store,
                    silver_query=silver_query,
                    connection_repo=connection_repo,
                )
            },
            lineage_resolver=EnergyRecordLineageResolver(
                ops_store=energy_ops_store,
                delivery_workflow_id_resolver=delivery_resolver,
            ),
        )
        if isinstance(energy_ops_store, InMemoryEnergyOpsStore)
        else None
    )
    health_overview_provider = (
        EnergyHealthOverviewProvider(ops_store=energy_ops_store)
        if energy_ops_store is not None
        else None
    )
    lineage_search_provider = (
        EnergyLineageSearchProvider(ops_store=energy_ops_store)
        if energy_ops_store is not None
        else None
    )
    app = FastAPI(title=manifest.display_title or "Energy API Module Test", version="0.1.0")
    app.state.settings = settings or RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    app.state.api_host = ApiHostServices(
        authz_runtime=authz_runtime,
        platform_ops_store=platform_ops_store,
        module_catalog=compose_api_module_catalog((manifest,)),
        module_extensions=ApiModuleExtensions(
            delivery_workflow_id_resolver=delivery_resolver,
            workflow_presentation_resolver=RuleBasedWorkflowPresentationResolver(
                ENERGY_WORKFLOW_PRESENTATION_RULES
            ),
            entity_catalog_provider=entity_catalog_provider,
            health_overview_provider=health_overview_provider,
            lineage_search_provider=lineage_search_provider,
            module_state={ENERGY_STATE_KEY: state},
        ),
    )
    _register_exception_handlers(app)
    for ext_router in MODULE_EXTENSION_ROUTERS:
        app.include_router(ext_router)
    for router in api_mod.routers:
        app.include_router(router)
    return app


def build_energy_cockpit_app() -> EnergyCockpitEnv:
    """Build a seeded standalone Energy Operations Cockpit TestClient environment."""
    now = datetime.now(UTC)
    sample = build_cockpit_sample_data(now)
    storage = FakeObjectStorage(
        {
            sample.batch.bronze_uri: sample.bronze_raw,
            sample.gz_batch.bronze_uri: sample.gz_raw,
            "quarantine/landis/b1.parquet": make_quarantine_parquet_bytes(),
        }
    )
    energy_store = InMemoryEnergyOpsStore(
        batches=(sample.batch, sample.gz_batch),
        jobs=(sample.job,),
        slices=(sample.slc, sample.slc_delivered),
        deliveries=(sample.delivery, sample.delivered_entry),
        meter_events=(sample.meter_event,),
        meters=(sample.meter,),
        traces=(sample.trace_item,),
    )
    platform_store = InMemoryPlatformOpsStore(
        deliveries=(sample.delivery, sample.delivered_entry),
    )
    temporal_ops = FakeEnergyTemporalOps(
        {
            sample.job.temporal_workflow_id: LiveExtractionProgressDto(
                correlation_id=sample.job.correlation_id,
                total_slices=2,
                dispatched_slices=2,
                completed_slices=1,
                failed_slices=1,
                timed_out_slices=0,
            )
        }
    )
    harness = OidcTestHarness()
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
        object_storage=storage,
        quarantine_query=ParquetQuarantineQueryAdapter(object_storage=storage),
        temporal_ops=temporal_ops,
    )
    return (TestClient(app), harness, energy_store, platform_store, temporal_ops)


def build_energy_operations_client() -> tuple[
    TestClient,
    OidcTestHarness,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    InMemoryDisconnectPolicyRepo,
    InMemoryDeviceCommandRepo,
    StubIngressDispatcher,
]:
    """Build a standalone Energy Operations TestClient for calendar and device command tests."""
    harness = OidcTestHarness()
    energy_store = InMemoryEnergyOpsStore()
    platform_store = InMemoryPlatformOpsStore()
    policy_repo = InMemoryDisconnectPolicyRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    dispatcher = StubIngressDispatcher()
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
        disconnect_policy_repo=policy_repo,
        device_command_repo=cmd_repo,
        ingress_dispatcher=dispatcher,
    )
    return (
        TestClient(app),
        harness,
        energy_store,
        platform_store,
        policy_repo,
        cmd_repo,
        dispatcher,
    )
