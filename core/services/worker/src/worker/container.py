"""Lifecycle-managed Layer-1 WorkerDependencies container and teardown helper."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

import httpx
import structlog
from temporalio.client import Interceptor as ClientInterceptor
from temporalio.worker import Interceptor as WorkerInterceptor

from audit import DatabaseProviderRawEventRepository
from config import RuntimeSettings
from connections import (
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
)
from correlation import CorrelationExpiryActivities, CorrelationRepositoryPort
from database import SessionProviderPort
from delivery_ledger import (
    DatabaseProviderDeliveryLedgerRepository,
    TwoPhaseDeliveryExecutor,
)
from entity_map import DatabaseProviderGlobalEntityMapRepository
from entity_sync import ConnectionEntitySyncActivities, EntityInitialPushActivities
from http_client import DistributedOAuth2TokenManager, ResilientHttpClient, SoapMtlsClient
from notification import NotificationActivities, NotificationRetentionService
from pubsub import ConnectionBrokerPool
from runtime import ModuleManifest, StreamTriggerSpec
from runtime.worker import (
    RuntimeContext,
    WorkerModuleBundle,
    WorkerModuleSpec,
    WorkerTenancyBundle,
)
from secret_store import SecretProviderPort
from security import scrub_string_value
from storage.claim_check import ClaimCheckRouter
from storage.ports import ObjectStoragePort
from temporal import (
    StreamCorrelationResolverPort,
    WorkflowCatalog,
)
from worker.declarative_wiring import (
    auto_bind_stream_correlation_resolvers,
    discover_manifest_egress_slugs,
)
from worker.pubsub_publisher import ConnectionBackedCommandMessagePublisher

logger = structlog.get_logger(__name__)

_RESOURCE_CLOSE_TIMEOUT_SECONDS = 10.0


async def _close_resources_safely(
    closers: list[tuple[str, Callable[[], Awaitable[None]]]],
) -> None:
    """Close every resource independently with bounded timeout so one hang never leaks the rest."""
    pending_base_exc: BaseException | None = None
    for resource_name, close_fn in closers:
        try:
            await asyncio.wait_for(close_fn(), timeout=_RESOURCE_CLOSE_TIMEOUT_SECONDS)
        except Exception as exc:  # Shutdown cleanup must close every remaining resource
            logger.exception(
                "worker_resource_close_failed",
                resource=resource_name,
                error=scrub_string_value(str(exc)),
            )
        # Shutdown teardown must finish closing remaining pools before re-raising BaseException.
        except BaseException as exc:
            if pending_base_exc is None:
                pending_base_exc = exc
            logger.exception(
                "worker_resource_close_interrupted",
                resource=resource_name,
                error=scrub_string_value(str(exc)),
            )
    if pending_base_exc is not None:
        raise pending_base_exc


async def close_partial_startup_resources(
    *,
    notification_http_client: httpx.AsyncClient | None,
    module_bundles: Sequence[WorkerModuleBundle],
    command_message_publisher: ConnectionBackedCommandMessagePublisher | None,
    oauth2_token_manager: DistributedOAuth2TokenManager | None,
    http_client: ResilientHttpClient | None,
    db_closers: Sequence[tuple[str, Callable[[], Awaitable[None]]]],
) -> None:
    """Close partially constructed worker startup resources in reverse dependency order."""
    teardown: list[tuple[str, Callable[[], Awaitable[None]]]] = []
    if notification_http_client is not None:
        teardown.append(("notification_http_client", notification_http_client.aclose))
    for built_bundle in reversed(module_bundles):
        teardown.append((f"module:{built_bundle.module_name}", built_bundle.aclose))
    if command_message_publisher is not None:
        teardown.append(("command_message_publisher", command_message_publisher.aclose))
    if oauth2_token_manager is not None:
        teardown.append(("oauth2_token_manager", oauth2_token_manager.aclose))
    if http_client is not None:
        teardown.append(("http_client", http_client.aclose))
    teardown.extend(db_closers)
    await _close_resources_safely(teardown)


@dataclass
class WorkerDependencies:
    """Lifecycle-managed Layer-1 worker dependencies + composed module bundles."""

    settings: RuntimeSettings
    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    http_client: ResilientHttpClient
    soap_client: SoapMtlsClient
    claim_check_router: ClaimCheckRouter
    gem_repo: DatabaseProviderGlobalEntityMapRepository
    delivery_ledger_repo: DatabaseProviderDeliveryLedgerRepository
    connection_repo: DatabaseProviderConnectionRepository
    secret_provider: SecretProviderPort | None
    sync_run_repo: DatabaseProviderSyncRunRepository
    raw_event_repo: DatabaseProviderRawEventRepository
    oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None
    oauth2_token_manager: DistributedOAuth2TokenManager | None
    delivery_executor: TwoPhaseDeliveryExecutor
    broker_pool: ConnectionBrokerPool
    command_message_publisher: ConnectionBackedCommandMessagePublisher
    notification_http_client: httpx.AsyncClient
    notification_activities: NotificationActivities
    notification_retention_service: NotificationRetentionService
    manifests: tuple[ModuleManifest, ...]
    worker_modules: tuple[WorkerModuleSpec, ...]
    module_bundles: tuple[WorkerModuleBundle, ...]
    workflow_catalog: WorkflowCatalog
    stream_triggers: Mapping[str, StreamTriggerSpec]
    passthrough_modules: tuple[str, ...]
    egress_rate_limits: Mapping[str, float]
    notification_link_templates: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({})
    )
    static_egress_slugs: tuple[str, ...] = field(default=())
    correlation_repo: CorrelationRepositoryPort | None = None
    runtime_context: RuntimeContext | None = None
    mtls_configured: bool = False
    mtls_dir: Path | None = None
    tenancy_bundle: WorkerTenancyBundle | None = None
    db_closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()
    temporal_client_interceptors: tuple[ClientInterceptor, ...] = ()
    temporal_worker_interceptors: tuple[WorkerInterceptor, ...] = ()
    entity_sync_activities: EntityInitialPushActivities | None = None
    connection_sync_activities: ConnectionEntitySyncActivities | None = None
    correlation_expiry_activities: CorrelationExpiryActivities | None = None

    async def _collect_egress_slugs_in_active_scope(self, slugs: set[str]) -> None:
        slugs.update(await discover_manifest_egress_slugs(self.manifests, self.connection_repo))

    async def discover_egress_slugs(self) -> tuple[str, ...]:
        """Collect validated outbound egress queue slugs across all enabled modules."""
        slugs: set[str] = set(self.static_egress_slugs)
        if self.tenancy_bundle is None:
            await self._collect_egress_slugs_in_active_scope(slugs)
            return tuple(sorted(slugs))
        tenant_ids = await self.tenancy_bundle.list_active_tenant_ids()
        for tenant_id in tenant_ids:
            with self.tenancy_bundle.bound_tenant_scope(tenant_id):
                await self._collect_egress_slugs_in_active_scope(slugs)
        return tuple(sorted(slugs))

    def build_stream_correlation_resolvers(self) -> Mapping[str, StreamCorrelationResolverPort]:
        """Auto-bind Layer-1 PlatformStreamCorrelationResolver for declarative signal triggers."""
        return auto_bind_stream_correlation_resolvers(self.manifests, self.correlation_repo)

    def all_activity_handlers(self) -> tuple[object, ...]:
        """Return all platform + module activity handlers for declarative tier collection."""
        handlers: list[object] = [self.notification_activities]
        if self.connection_sync_activities is not None:
            handlers.append(self.connection_sync_activities)
        if self.entity_sync_activities is not None:
            handlers.append(self.entity_sync_activities)
        if self.correlation_expiry_activities is not None:
            handlers.append(self.correlation_expiry_activities)
        for bundle in self.module_bundles:
            handlers.extend(bundle.activity_handlers)
        return tuple(handlers)

    async def aclose(self) -> None:
        """Close all module bundles and pooled HTTP, Kafka, OAuth2, and PostgreSQL resources."""
        closers: list[tuple[str, Callable[[], Awaitable[None]]]] = [
            (f"module:{bundle.module_name}", bundle.aclose)
            for bundle in reversed(self.module_bundles)
        ]
        closers.append(("command_message_publisher", self.command_message_publisher.aclose))
        if self.oauth2_token_manager is not None:
            closers.append(("oauth2_token_manager", self.oauth2_token_manager.aclose))
        closers.extend(
            (
                ("notification_http_client", self.notification_http_client.aclose),
                ("http_client", self.http_client.aclose),
                *self.db_closers,
            )
        )
        await _close_resources_safely(closers)


def assemble_module_bundles(
    *,
    resolved_modules: Sequence[WorkerModuleSpec],
    runtime_context: RuntimeContext,
    module_bundles: list[WorkerModuleBundle],
) -> None:
    """Build and validate lifecycle bundles across all enabled worker modules."""
    seen_module_names: set[str] = set()
    for mod_spec in resolved_modules:
        clean_mod_name = mod_spec.name
        if clean_mod_name in seen_module_names:
            raise ValueError(f"Duplicate WorkerModuleSpec '{clean_mod_name}'.")
        seen_module_names.add(clean_mod_name)
        bundle = mod_spec.build_bundle(runtime_context)
        module_bundles.append(bundle)


def merge_notification_link_templates(
    manifests: Sequence[ModuleManifest],
) -> Mapping[str, str]:
    """Merge declarative module notification link templates with fail-closed conflict checks."""
    merged: dict[str, str] = {}
    owners: dict[str, str] = {}
    for manifest in manifests:
        for evt, tmpl in manifest.notification_link_templates.items():
            if evt in owners and merged[evt] != tmpl:
                raise ValueError(
                    f"Conflicting notification_link_templates for '{evt}' between "
                    f"'{owners[evt]}' and '{manifest.name}'."
                )
            owners[evt] = manifest.name
            merged[evt] = tmpl
    return MappingProxyType(merged)


__all__ = [
    "WorkerDependencies",
    "_close_resources_safely",
    "assemble_module_bundles",
    "close_partial_startup_resources",
    "merge_notification_link_templates",
]
