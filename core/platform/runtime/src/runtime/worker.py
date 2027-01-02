"""Worker-container-only RuntimeContext, WorkerModuleSpec, and stream-trigger validation."""

from __future__ import annotations

import importlib
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from types import MappingProxyType

from temporalio.client import Interceptor as ClientInterceptor
from temporalio.worker import Interceptor as WorkerInterceptor

from config import RuntimeSettings
from connections import EntityRecordIngestorRegistry
from database import SessionProviderPort
from runtime._entity_sync_composer import compose_syncable_entities
from runtime._ingress_composer import (
    compose_correlation_expiry_handlers,
    compose_inbound_handlers,
)
from runtime._worker_context import RuntimeContext
from runtime.loader import resolve_callable_ref
from runtime.manifest import ModuleManifest, StreamTriggerSpec, TenancyManifest
from secret_store import SecretProviderPort
from storage.ports import ObjectStoragePort
from temporal import (
    StreamDispatchMode,
    WorkflowCatalog,
    WorkflowTenantScopePort,
    discover_workflow_catalog,
    is_workflow_module_name,
)


@dataclass(frozen=True)
class WorkerModuleBundle:
    """Lifecycle-managed activity handlers and closers for one module."""

    module_name: str
    activity_handlers: tuple[object, ...] = ()
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()

    async def aclose(self) -> None:
        for _, close_fn in reversed(self.closers):
            await close_fn()


@dataclass(frozen=True)
class WorkerModuleSpec:
    """Lazy worker-only registration synthesized from declarative ``ModuleManifest`` refs."""

    name: str
    build_bundle: Callable[[RuntimeContext], WorkerModuleBundle]
    workflow_classes: tuple[type[object], ...] = ()
    has_entity_ingestors: bool = False
    has_syncable_entities: bool = False
    has_correlation_expiry_handlers: bool = False
    validate_startup_config: Callable[[RuntimeSettings, Mapping[str, str] | None], None] | None = (
        None
    )

    def __post_init__(self) -> None:
        clean = self.name.strip().lower()
        if not clean:
            raise ValueError("WorkerModuleSpec.name must be non-empty.")
        object.__setattr__(self, "name", clean)


def _resolve_declarative_worker_module(manifest: ModuleManifest) -> WorkerModuleSpec:
    """Synthesize a ``WorkerModuleSpec`` purely from declarative ``ModuleManifest`` refs."""
    wf_classes: list[type[object]] = []
    seen_wf_classes: set[type[object]] = set()
    for wf_ref in manifest.workflow_classes:
        res = resolve_callable_ref(wf_ref)
        if res.is_err:
            raise RuntimeError(
                f"Failed to load workflow class '{wf_ref}' for '{manifest.name}': "
                f"{res.unwrap_err().message}"
            )
        cls_obj = res.unwrap()
        if not isinstance(cls_obj, type):
            raise TypeError(
                f"Workflow reference '{wf_ref}' for '{manifest.name}' must be a class, "
                f"got {type(cls_obj).__name__}."
            )
        if cls_obj not in seen_wf_classes:
            seen_wf_classes.add(cls_obj)
            wf_classes.append(cls_obj)

    for pkg_name in manifest.workflow_packages:
        clean_pkg = pkg_name.strip()
        if not clean_pkg:
            continue
        pkg = importlib.import_module(clean_pkg)
        discovered = discover_workflow_catalog(pkg, module_name_filter=is_workflow_module_name)
        for cls_obj in discovered.all_workflows():
            if cls_obj not in seen_wf_classes:
                seen_wf_classes.add(cls_obj)
                wf_classes.append(cls_obj)

    activity_factories: list[tuple[str, Callable[[RuntimeContext], object]]] = []
    for reg in manifest.activity_registrations:
        res = resolve_callable_ref(reg.factory)
        if res.is_err:
            raise RuntimeError(
                f"Failed to load activity factory '{reg.factory}' for '{manifest.name}': "
                f"{res.unwrap_err().message}"
            )
        factory_obj = res.unwrap()
        if not callable(factory_obj):
            raise TypeError(
                f"Activity factory '{reg.factory}' for '{manifest.name}' is not callable "
                f"(got {type(factory_obj).__name__})."
            )
        activity_factories.append((reg.name or str(reg.factory), factory_obj))

    validators: list[Callable[[RuntimeSettings, Mapping[str, str] | None], None]] = []
    for val_ref in manifest.startup_validators:
        res = resolve_callable_ref(val_ref)
        if res.is_err:
            raise RuntimeError(
                f"Failed to load startup validator '{val_ref}' for '{manifest.name}': "
                f"{res.unwrap_err().message}"
            )
        val_obj = res.unwrap()
        if not callable(val_obj):
            raise TypeError(
                f"Startup validator '{val_ref}' for '{manifest.name}' is not callable "
                f"(got {type(val_obj).__name__})."
            )
        validators.append(val_obj)

    def _validate_all(settings: RuntimeSettings, environ: Mapping[str, str] | None = None) -> None:
        for validator in validators:
            validator(settings, environ)

    def _build_bundle(context: RuntimeContext) -> WorkerModuleBundle:
        handlers: list[object] = []
        for _, factory in activity_factories:
            built = factory(context)
            if isinstance(built, tuple | list):
                handlers.extend(built)
            elif built is not None:
                handlers.append(built)
        return WorkerModuleBundle(
            module_name=manifest.name,
            activity_handlers=tuple(handlers),
        )

    return WorkerModuleSpec(
        name=manifest.name,
        workflow_classes=tuple(wf_classes),
        has_entity_ingestors=manifest.entity_ingestors_factory is not None,
        has_syncable_entities=bool(manifest.syncable_entity_factories),
        has_correlation_expiry_handlers=bool(manifest.correlation_expiry_handlers),
        build_bundle=_build_bundle,
        validate_startup_config=_validate_all if validators else None,
    )


def compose_entity_ingestors(
    manifests: Sequence[ModuleManifest],
    context: RuntimeContext,
) -> EntityRecordIngestorRegistry:
    """Compose Open-Closed entity record ingestors across all enabled solutions and apps."""
    merged = EntityRecordIngestorRegistry()
    for manifest in manifests:
        if manifest.entity_ingestors_factory is None:
            continue
        res = resolve_callable_ref(manifest.entity_ingestors_factory)
        if res.is_err:
            raise RuntimeError(
                f"Failed to load entity_ingestors_factory '{manifest.entity_ingestors_factory}' "
                f"for '{manifest.name}': {res.unwrap_err().message}"
            )
        factory = res.unwrap()
        if not callable(factory):
            raise TypeError(
                f"entity_ingestors_factory '{manifest.entity_ingestors_factory}' for "
                f"'{manifest.name}' is not callable."
            )
        reg = factory(context)
        if not isinstance(reg, EntityRecordIngestorRegistry):
            raise TypeError(
                f"entity_ingestors_factory '{manifest.entity_ingestors_factory}' for "
                f"'{manifest.name}' must return EntityRecordIngestorRegistry, "
                f"got {type(reg).__name__}."
            )
        merged.merge(reg, fail_on_duplicate=True)
    return merged


def resolve_worker_modules(manifests: Sequence[ModuleManifest]) -> tuple[WorkerModuleSpec, ...]:
    """Lazily resolve declarative worker registrations for each enabled ``ModuleManifest``."""
    resolved: list[WorkerModuleSpec] = []
    for manifest in manifests:
        if (
            manifest.workflow_classes
            or manifest.workflow_packages
            or manifest.activity_registrations
            or manifest.startup_validators
            or manifest.entity_ingestors_factory is not None
            or manifest.syncable_entity_factories
            or manifest.inbound_handlers
            or manifest.correlation_expiry_handlers
        ):
            resolved.append(_resolve_declarative_worker_module(manifest))
    return tuple(resolved)


def validate_stream_triggers_against_catalog(
    manifests: Sequence[ModuleManifest],
    workflow_catalog: WorkflowCatalog,
) -> Mapping[str, StreamTriggerSpec]:
    """Fail-closed boot validation linking declarative ``StreamTriggerSpec``s to ``WorkflowCatalog``."""
    triggers_by_name: dict[str, StreamTriggerSpec] = {}
    owners: dict[str, str] = {}
    for manifest in manifests:
        for trigger in manifest.stream_triggers:
            if trigger.trigger_name in triggers_by_name:
                raise ValueError(
                    f"Duplicate stream trigger '{trigger.trigger_name}' declared by "
                    f"'{owners[trigger.trigger_name]}' and '{manifest.name}'."
                )
            if trigger.dispatch_mode is StreamDispatchMode.DIRECT_INGEST:
                if trigger.direct_handler_factory is None:
                    raise ValueError(
                        f"Module '{manifest.name}' DIRECT_INGEST trigger '{trigger.trigger_name}' "
                        "requires direct_handler_factory."
                    )
                triggers_by_name[trigger.trigger_name] = trigger
                owners[trigger.trigger_name] = manifest.name
                continue
            if trigger.workflow_type_name is None or trigger.task_queue is None:
                raise ValueError(
                    f"Module '{manifest.name}' stream trigger '{trigger.trigger_name}' "
                    "requires workflow_type_name and task_queue."
                )
            wf_tier = workflow_catalog.tier_for_workflow_type(trigger.workflow_type_name)
            if wf_tier is None:
                raise ValueError(
                    f"Module '{manifest.name}' stream trigger '{trigger.trigger_name}' targets "
                    f"unregistered workflow '{trigger.workflow_type_name}'."
                )
            if wf_tier is not trigger.task_queue:
                raise ValueError(
                    f"Module '{manifest.name}' stream trigger '{trigger.trigger_name}' targets "
                    f"task_queue '{trigger.task_queue.value}' but workflow "
                    f"'{trigger.workflow_type_name}' is registered on '{wf_tier.value}'."
                )
            triggers_by_name[trigger.trigger_name] = trigger
            owners[trigger.trigger_name] = manifest.name
    return MappingProxyType({k: triggers_by_name[k] for k in sorted(triggers_by_name)})


@dataclass(frozen=True)
class WorkerTenancyContext:
    """Host inputs passed into ``TenancyManifest.worker_tenancy_factory`` at startup."""

    settings: RuntimeSettings
    base_object_storage: ObjectStoragePort
    base_secret_provider: SecretProviderPort | None = None


@dataclass(frozen=True)
class WorkerTenancyBundle:
    """Protocol-typed multi-tenant worker runtime adapters returned by ``integrena.tenancy``."""

    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    workflow_scope: WorkflowTenantScopePort
    bound_tenant_scope: Callable[[str], AbstractContextManager[None]]
    list_active_tenant_ids: Callable[[], Awaitable[tuple[str, ...]]]
    ping: Callable[[], Awaitable[bool]]
    secret_provider: SecretProviderPort | None = None
    temporal_client_interceptors: tuple[ClientInterceptor, ...] = ()
    temporal_worker_interceptors: tuple[WorkerInterceptor, ...] = ()
    passthrough_modules: tuple[str, ...] = ()
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()


def resolve_worker_tenancy_bundle(
    manifest: TenancyManifest,
    context: WorkerTenancyContext,
) -> WorkerTenancyBundle:
    """Resolve and invoke ``TenancyManifest.worker_tenancy_factory`` (fail-closed)."""
    if manifest.worker_tenancy_factory is None:
        raise ValueError(
            f"TenancyManifest '{manifest.name}' does not define a worker_tenancy_factory."
        )
    factory_res = resolve_callable_ref(manifest.worker_tenancy_factory)
    if factory_res.is_err:
        err = factory_res.unwrap_err()
        raise RuntimeError(
            f"Failed to load worker tenancy factory for '{manifest.name}': {err.message}"
        )
    factory = factory_res.unwrap()
    if not callable(factory):
        raise TypeError(
            f"Worker tenancy factory for '{manifest.name}' is not callable "
            f"(got {type(factory).__name__})."
        )
    bundle = factory(context)
    if not isinstance(bundle, WorkerTenancyBundle):
        raise TypeError(
            f"Worker tenancy factory for '{manifest.name}' returned {type(bundle).__name__}, "
            "expected WorkerTenancyBundle."
        )
    return bundle


__all__ = [
    "RuntimeContext",
    "WorkerModuleBundle",
    "WorkerModuleSpec",
    "WorkerTenancyBundle",
    "WorkerTenancyContext",
    "compose_correlation_expiry_handlers",
    "compose_entity_ingestors",
    "compose_inbound_handlers",
    "compose_syncable_entities",
    "resolve_worker_modules",
    "resolve_worker_tenancy_bundle",
    "validate_stream_triggers_against_catalog",
]
