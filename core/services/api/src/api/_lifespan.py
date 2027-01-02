"""Production FastAPI lifespan builder with incremental plugin closers and bounded teardown."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable

import structlog
from fastapi import FastAPI

from api._lifespan_authz import build_authz_runtime, resolve_startup_tenancy
from api.adapters import (
    CachingConnectionRepository,
    CachingWebhookEndpointRepository,
    DatabaseProviderReplayLedgerAdapter,
    DeclarativePipelineCatalogAdapter,
    KafkaConnectionTopicInspector,
    KafkaDataWebhookIngressAdapter,
    KafkaRawEventReplayDispatcher,
    ObjectStoragePathInspector,
    RepositoryConnectionHealthAdapter,
    SqlAlchemyPlatformOpsStore,
    TemporalOpsAdapter,
    build_object_storage_from_settings,
)
from api.ports import ApiRuntime
from audit import DatabaseProviderRawEventRepository
from audit.stream_archive.reader import TieredAuditPayloadReader
from authz import OidcJwksTokenVerifierAdapter
from calendars.adapters import DatabaseProviderCalendarRepository
from config import RuntimeEnvironment, RuntimeSettings, TenancyMode
from connections import (
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
    GenericRestDiscoveryConnector,
)
from correlation import (
    DatabaseProviderCorrelationRepository,
    DatabaseProviderWorkflowLinkRepository,
)
from database import DatabaseProvider, SessionProviderPort
from entity_map import (
    DatabaseProviderEntitySyncRouteRepository,
    DatabaseProviderGlobalEntityMapRepository,
)
from http_api import (
    ApiTenancyBundle,
    PlatformCommandCorrelationResolver,
    PlatformHealthOverviewService,
    PlatformLineageSearchService,
    PlatformPipelineMetricsService,
    PlatformWorkflowEnricher,
)
from http_client import (
    DistributedOAuth2TokenManager,
    ResilientHttpClient,
    resolve_mtls_config_from_dir,
)
from notification import (
    NotificationAdminService,
    NotificationInboxService,
    NotificationPreferenceService,
    SqlAlchemyNotificationUnitOfWork,
)
from notification.facade import (
    NotificationExecutionContext,
    create_platform_notify_backend,
)
from notification.temporal.trigger import TemporalNotificationDispatchTrigger
from observability import ObservabilityContainer
from policies import DatabaseProviderPolicyRepository
from pubsub import KafkaOffsetSeekReader, build_kafka_security_config_from_env
from replay import UniversalReplayCoordinator
from runtime import ModuleManifest
from runtime.api import (
    ApiHostContext,
    ApiModuleExtensions,
    ApiModuleSpec,
    compose_api_module_extensions,
    compose_syncable_entities,
)
from runtime.catalog import ApiModuleCatalog
from security import SsrfPolicy
from storage import ObjectStoragePort
from strace import DatabaseProviderTraceRepository
from temporal import TemporalConnectionConfig
from temporal.index import DatabaseProviderWorkflowIndexRepository
from webhooks import DatabaseProviderWebhookEndpointRepository

logger = structlog.get_logger(__name__)

_API_SERVICE_NAME = "integrena-api"
_API_SERVICE_ROLE = "api"


def _resolve_api_notification_context() -> NotificationExecutionContext:
    raw = structlog.contextvars.get_contextvars().get("correlation_id")
    corr = raw.strip() if isinstance(raw, str) and raw.strip() else None
    return NotificationExecutionContext(
        source_service=_API_SERVICE_ROLE,
        correlation_id=corr,
        execution_seed=corr,
    )


_RESOURCE_CLOSE_TIMEOUT_SECONDS = 10.0


def build_production_lifespan(
    *,
    resolved: RuntimeSettings,
    resolved_api_modules: tuple[ApiModuleSpec, ...],
    module_catalog: ApiModuleCatalog,
    resolved_manifests: tuple[ModuleManifest, ...] = (),
) -> Callable[[FastAPI], contextlib.AbstractAsyncContextManager[None]]:
    """Build the FastAPI lifespan manager with LIFO module teardown and bounded timeouts."""

    @contextlib.asynccontextmanager
    async def _lifespan(application: FastAPI) -> AsyncIterator[None]:
        is_local = resolved.env is RuntimeEnvironment.LOCAL
        cell_org_unit_id = resolved.cell_org_unit_id
        raw_db_provider: DatabaseProvider | None = None
        db_provider: SessionProviderPort | None = None
        tenancy_bundle: ApiTenancyBundle | None = None
        token_verifier: OidcJwksTokenVerifierAdapter | None = None
        temporal_ops: TemporalOpsAdapter | None = None
        data_webhook_ingress: KafkaDataWebhookIngressAdapter | None = None
        discovery_http_client: ResilientHttpClient | None = None
        oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None = None
        oauth2_token_manager: DistributedOAuth2TokenManager | None = None
        observability: ObservabilityContainer | None = None
        registered_plugin_closers: list[tuple[str, Callable[[], Awaitable[None]]]] = []
        try:
            observability = ObservabilityContainer.from_env(service_name=_API_SERVICE_NAME)
            application.state.observability = observability
            observability.record_service_startup(role=_API_SERVICE_ROLE, env=resolved.env.value)
            if not is_local and resolved.authz_manifest_path is None:
                logger.error(
                    "ops_api_missing_authz_manifest_non_local",
                    env=resolved.env.value,
                    instance_id=resolved.instance_id,
                )
                raise RuntimeError(
                    "INTEGRENA_AUTHZ_MANIFEST_PATH is required in non-local environments."
                )

            base_object_storage: ObjectStoragePort = build_object_storage_from_settings(resolved)
            (
                tenancy_bundle,
                token_cipher,
                base_secret_provider,
                base_directory,
                policy_rules,
            ) = resolve_startup_tenancy(
                resolved=resolved,
                base_object_storage=base_object_storage,
                registered_plugin_closers=registered_plugin_closers,
            )
            if tenancy_bundle is not None:
                db_provider = tenancy_bundle.db_provider
                object_storage = tenancy_bundle.object_storage
                secret_provider = tenancy_bundle.secret_provider
                directory = tenancy_bundle.authz_directory
            else:
                raw_db_provider = DatabaseProvider.from_url(
                    resolved.database_url,
                    pool_size=resolved.db_pool_size,
                    max_overflow=resolved.db_max_overflow,
                    pool_recycle=resolved.db_pool_recycle_seconds,
                    pool_timeout=float(resolved.db_pool_timeout_seconds),
                    statement_cache_size=resolved.db_statement_cache_size,
                    command_timeout_seconds=float(resolved.db_command_timeout_seconds),
                )
                db_provider = raw_db_provider
                object_storage = base_object_storage
                secret_provider = base_secret_provider
                directory = base_directory

            tenant_scope_resolver = (
                tenancy_bundle.active_tenant_scope if tenancy_bundle is not None else None
            )
            platform_ops_store = SqlAlchemyPlatformOpsStore(db_provider=db_provider)
            connection_repo = CachingConnectionRepository(
                DatabaseProviderConnectionRepository(db_provider=db_provider),
                tenant_scope_resolver=tenant_scope_resolver,
            )
            correlation_repo = DatabaseProviderCorrelationRepository(db_provider=db_provider)
            workflow_link_repo = DatabaseProviderWorkflowLinkRepository(db_provider=db_provider)
            sync_run_repo = DatabaseProviderSyncRunRepository(db_provider=db_provider)
            gem_repo = DatabaseProviderGlobalEntityMapRepository(db_provider=db_provider)
            sync_route_repo = DatabaseProviderEntitySyncRouteRepository(db_provider=db_provider)
            syncable_entities = compose_syncable_entities(resolved_manifests, db_provider)
            raw_event_repo = DatabaseProviderRawEventRepository(db_provider=db_provider)
            trace_repo = DatabaseProviderTraceRepository(db_provider=db_provider)
            webhook_endpoint_repo = CachingWebhookEndpointRepository(
                DatabaseProviderWebhookEndpointRepository(db_provider=db_provider),
                tenant_scope_resolver=tenant_scope_resolver,
            )
            policy_repo = DatabaseProviderPolicyRepository(db_provider=db_provider)
            policy_registry = module_catalog.policy_type_registry
            calendar_repo = DatabaseProviderCalendarRepository(db_provider=db_provider)
            ssrf_policy = SsrfPolicy.from_cell_config(
                allow_http=is_local,
                allow_loopback=is_local,
                allow_private_ips=resolved.egress_allow_private_ips,
                allowed_hosts=resolved.egress_allowed_hosts,
                allowed_cidrs=resolved.egress_allowed_cidrs,
            )
            mtls_config = resolve_mtls_config_from_dir(resolved.mtls_dir)
            discovery_http_client = ResilientHttpClient(
                ssrf_policy=ssrf_policy,
                timeout_seconds=10.0,
                mtls_config=mtls_config,
            )
            discovery_connector = GenericRestDiscoveryConnector(
                discovery_http_client,
                catalog=module_catalog.discovery_catalog,
            )
            if token_cipher is not None:
                oauth2_db = (
                    tenancy_bundle.oauth2_db_provider
                    if tenancy_bundle is not None and tenancy_bundle.oauth2_db_provider is not None
                    else db_provider
                )
                oauth2_token_store = DatabaseProviderOAuth2TokenRepository(
                    db_provider=oauth2_db,
                    cipher=token_cipher,
                )
                oauth2_token_manager = DistributedOAuth2TokenManager.create(
                    token_store=oauth2_token_store,
                    ssrf_policy=ssrf_policy,
                )
            topic_inspector = KafkaConnectionTopicInspector(
                secret_provider=secret_provider,
                oauth2_token_manager=oauth2_token_manager,
                ssrf_policy=ssrf_policy,
                mtls_dir=resolved.mtls_dir,
            )
            path_inspector = ObjectStoragePathInspector(object_storage=object_storage)
            workflow_index_repo = (
                DatabaseProviderWorkflowIndexRepository(db_provider=db_provider)
                if resolved.tenancy_mode is TenancyMode.DEDICATED
                else None
            )
            temporal_ops = TemporalOpsAdapter(
                connection_config=TemporalConnectionConfig(
                    target_host=resolved.temporal_address,
                    namespace=resolved.temporal_namespace,
                    identity=f"{resolved.instance_id}-ops-api",
                ),
                replay_workflow_name=module_catalog.default_replay_workflow_name,
                connection_entity_sync_workflow_name=(
                    module_catalog.default_connection_sync_workflow_name
                ),
                workflow_scope=tenancy_bundle.workflow_scope
                if tenancy_bundle is not None
                else None,
                client_interceptors=(
                    tenancy_bundle.temporal_client_interceptors
                    if tenancy_bundle is not None
                    else ()
                ),
                workflow_index=workflow_index_repo,
            )
            data_webhook_ingress = KafkaDataWebhookIngressAdapter.from_settings(resolved)
            kafka_seek_reader = (
                KafkaOffsetSeekReader(
                    bootstrap_servers=resolved.kafka_bootstrap_servers,
                    security=build_kafka_security_config_from_env(is_local=is_local),
                    client_id=f"{resolved.instance_id}-ops-api-seek",
                )
                if resolved.kafka_bootstrap_servers.strip()
                else None
            )
            tiered_payload_reader = TieredAuditPayloadReader(
                object_storage=object_storage,
                seek_reader=kafka_seek_reader,
            )
            raw_event_replayer = (
                KafkaRawEventReplayDispatcher(
                    publisher=data_webhook_ingress.publisher,
                    object_storage=object_storage,
                    tiered_payload_reader=tiered_payload_reader,
                    webhook_endpoint_repo=webhook_endpoint_repo,
                    connection_repo=connection_repo,
                    default_app_slug=resolved.mt_app_slug,
                    require_tenant_id=resolved.tenancy_mode is TenancyMode.MULTI_TENANT,
                    tenant_scope_resolver=tenant_scope_resolver,
                )
                if data_webhook_ingress is not None
                else None
            )
            resolved_db = db_provider

            def _make_notification_uow() -> SqlAlchemyNotificationUnitOfWork:
                return SqlAlchemyNotificationUnitOfWork(resolved_db)

            notification_trigger = TemporalNotificationDispatchTrigger(
                client_resolver=temporal_ops.resolve_client,
                workflow_scope=tenancy_bundle.workflow_scope if tenancy_bundle else None,
            )
            notification_inbox = NotificationInboxService(uow_factory=_make_notification_uow)
            notification_admin = NotificationAdminService(
                uow_factory=_make_notification_uow,
                dispatcher=notification_trigger,
            )
            notification_prefs = NotificationPreferenceService(uow_factory=_make_notification_uow)
            module_ctx = ApiHostContext(
                settings=resolved,
                db_provider=db_provider,
                platform_ops_store=platform_ops_store,
                object_storage=object_storage,
                workflow_query=temporal_ops,
                workflow_ops=temporal_ops,
                replay_dispatcher=temporal_ops,
                ingress_dispatcher=temporal_ops,
                connection_repo=connection_repo,
                correlation_repo=correlation_repo,
                raw_event_repo=raw_event_repo,
                raw_event_query=raw_event_repo,
                raw_event_replayer=raw_event_replayer,
                policy_repo=policy_repo,
            )
            built_extensions: list[tuple[str, ApiModuleExtensions]] = []
            for module_spec in resolved_api_modules:
                if module_spec.build_extensions is None:
                    continue
                ext = module_spec.build_extensions(module_ctx)
                registered_plugin_closers.extend(ext.closers)
                built_extensions.append((module_spec.name, ext))
            built_extensions.append(
                (
                    "_platform_correlation",
                    ApiModuleExtensions(
                        command_correlation_resolver=PlatformCommandCorrelationResolver(
                            repository=correlation_repo
                        )
                    ),
                )
            )
            module_extensions = compose_api_module_extensions(built_extensions)

            replay_ledger_repo = DatabaseProviderReplayLedgerAdapter(db_provider=db_provider)
            replay_coordinator = UniversalReplayCoordinator(replay_ledger_repo)
            for mod_processor in module_extensions.replay_processors:
                replay_coordinator.register_processor(mod_processor)
            pipeline_metrics_service = PlatformPipelineMetricsService(
                db_provider=db_provider,
                entity_specs=module_catalog.entity_table_specs,
            )
            health_overview_service = PlatformHealthOverviewService(
                db_provider=db_provider,
                entity_specs=module_catalog.entity_table_specs,
                health_kpi_specs=module_catalog.health_kpi_specs,
            )
            lineage_search_service = PlatformLineageSearchService(
                db_provider=db_provider,
                entity_specs=module_catalog.entity_table_specs,
            )
            workflow_enricher = PlatformWorkflowEnricher(db_provider=db_provider)

            pipeline_catalog = DeclarativePipelineCatalogAdapter(
                specs=module_catalog.pipeline_specs,
                metrics_service=pipeline_metrics_service,
            )
            connection_health = RepositoryConnectionHealthAdapter(
                connection_repo=connection_repo,
                allowed_cert_root=resolved.mtls_dir,
            )

            token_verifier, authz_runtime = build_authz_runtime(
                resolved=resolved,
                ssrf_policy=ssrf_policy,
                module_catalog=module_catalog,
                directory=directory,
                policy_rules=policy_rules,
                tenancy_bundle=tenancy_bundle,
            )
            application.state.api_host = ApiRuntime(
                authz_runtime=authz_runtime,
                readiness_probe=(
                    tenancy_bundle.readiness_probe if tenancy_bundle is not None else None
                ),
                tenant_context_binder=(
                    tenancy_bundle.tenant_context_binder if tenancy_bundle is not None else None
                ),
                platform_ops_store=platform_ops_store,
                object_storage=object_storage,
                tiered_payload_reader=tiered_payload_reader,
                replay_coordinator=replay_coordinator,
                replay_ledger_repo=replay_ledger_repo,
                raw_event_replayer=raw_event_replayer,
                workflow_query=temporal_ops,
                workflow_ops=temporal_ops,
                workflow_index=workflow_index_repo,
                workflow_link_repo=workflow_link_repo,
                health_overview_service=health_overview_service,
                lineage_search_service=lineage_search_service,
                workflow_enricher=workflow_enricher,
                notification_inbox=notification_inbox,
                notification_admin=notification_admin,
                notification_prefs=notification_prefs,
                pipeline_catalog=pipeline_catalog,
                connection_health=connection_health,
                connection_repo=connection_repo,
                gem_repo=gem_repo,
                sync_route_repo=sync_route_repo,
                syncable_entities=syncable_entities,
                sync_run_repo=sync_run_repo,
                raw_event_repo=raw_event_repo,
                raw_event_query=raw_event_repo,
                trace_repo=trace_repo,
                webhook_endpoint_repo=webhook_endpoint_repo,
                webhook_directory=(
                    tenancy_bundle.webhook_directory if tenancy_bundle is not None else None
                ),
                ingress_tenant_binder=(
                    tenancy_bundle.ingress_tenant_binder if tenancy_bundle is not None else None
                ),
                policy_repo=policy_repo,
                policy_registry=policy_registry,
                calendar_repo=calendar_repo,
                discovery_connector=discovery_connector,
                topic_inspector=topic_inspector,
                path_inspector=path_inspector,
                sync_orchestrator=temporal_ops,
                ingress_dispatcher=temporal_ops,
                data_webhook_ingress=data_webhook_ingress,
                secret_provider=secret_provider,
                oauth2_token_store=oauth2_token_store,
                oauth2_token_manager=oauth2_token_manager,
                mtls_dir=resolved.mtls_dir,
                mtls_configured=mtls_config is not None,
                allow_http_endpoints=is_local,
                ssrf_policy=ssrf_policy,
                trusted_proxy_cidrs=resolved.trusted_proxy_cidrs,
                cell_org_unit_id=cell_org_unit_id,
                module_catalog=module_catalog,
                module_extensions=module_extensions,
            )
            application.state.notify_backend = create_platform_notify_backend(
                dispatcher=notification_trigger,
                default_source=_API_SERVICE_ROLE,
                context_resolver=_resolve_api_notification_context,
            )
            logger.info(
                "ops_api_production_runtime_initialized",
                instance_id=resolved.instance_id,
                env=resolved.env.value,
                cell_org_unit_id=cell_org_unit_id,
            )
            yield
        finally:
            application.state.notify_backend = None
            application.state.api_host = ApiRuntime(authz_runtime=None)
            application.state.observability = ObservabilityContainer.noop()
            obs_to_close = observability
            closers: tuple[tuple[str, Callable[[], Awaitable[None]] | None], ...] = (
                *reversed(registered_plugin_closers),
                (
                    "oauth2_token_manager",
                    oauth2_token_manager.aclose if oauth2_token_manager is not None else None,
                ),
                (
                    "discovery_http_client",
                    discovery_http_client.aclose if discovery_http_client is not None else None,
                ),
                (
                    "data_webhook_ingress",
                    data_webhook_ingress.aclose if data_webhook_ingress is not None else None,
                ),
                ("temporal_ops", temporal_ops.aclose if temporal_ops is not None else None),
                ("token_verifier", token_verifier.aclose if token_verifier is not None else None),
                ("db_provider", raw_db_provider.close if raw_db_provider is not None else None),
                (
                    "observability",
                    (lambda: asyncio.to_thread(obs_to_close.shutdown))
                    if obs_to_close is not None
                    else None,
                ),
            )
            for resource_name, close_fn in closers:
                if close_fn is None:
                    continue
                try:
                    await asyncio.wait_for(close_fn(), timeout=_RESOURCE_CLOSE_TIMEOUT_SECONDS)
                except TimeoutError:
                    logger.error(
                        "ops_api_resource_close_timed_out",
                        resource=resource_name,
                        timeout_seconds=_RESOURCE_CLOSE_TIMEOUT_SECONDS,
                        instance_id=resolved.instance_id,
                    )
                except Exception:
                    logger.exception(
                        "ops_api_resource_close_failed",
                        resource=resource_name,
                        instance_id=resolved.instance_id,
                    )
            logger.info("ops_api_production_runtime_closed", instance_id=resolved.instance_id)

    return _lifespan
