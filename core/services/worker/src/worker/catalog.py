"""Declarative workflow & stream-trigger catalog discovery driven by ModuleManifest + WorkerModuleSpec."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType

from correlation import (
    CORRELATION_EXPIRY_PASSTHROUGH_MODULES,
    CorrelationExpirySweepWorkflow,
)
from entity_sync import (
    ENTITY_SYNC_PASSTHROUGH_MODULES,
    ConnectionEntitySyncWorkflow,
    EntityInitialPushWorkflow,
)
from notification import NOTIFICATION_PASSTHROUGH_MODULES
from notification.temporal import workflows as notification_workflows
from runtime import ModuleManifest, StreamTriggerSpec, load_module_manifests
from runtime.worker import (
    WorkerModuleSpec,
    resolve_worker_modules,
    validate_stream_triggers_against_catalog,
)
from temporal import WorkflowCatalog, discover_workflow_catalog
from worker.audit_archiver import (
    PLATFORM_AUDIT_ARCHIVER_TRIGGER_NAME,
    build_platform_audit_archiver_trigger,
)
from worker.entity_sync_runtime import build_platform_entity_sync_triggers
from worker.ingress_runtime import build_platform_inbound_stream_triggers
from worker.webhook_stream import (
    PLATFORM_WEBHOOK_DATA_TRIGGER_NAME,
    build_platform_webhook_data_trigger,
)


def build_cell_workflow_catalog(worker_modules: Sequence[WorkerModuleSpec]) -> WorkflowCatalog:
    """Discover all ``@workflow_tier`` workflows across platform + enabled worker modules."""
    explicit_classes: list[type[object]] = []
    has_entity_ingestors = False
    has_syncable_entities = False
    has_correlation_expiry = False
    for mod_spec in worker_modules:
        explicit_classes.extend(mod_spec.workflow_classes)
        if mod_spec.has_entity_ingestors:
            has_entity_ingestors = True
        if mod_spec.has_syncable_entities:
            has_syncable_entities = True
        if mod_spec.has_correlation_expiry_handlers:
            has_correlation_expiry = True
    if has_entity_ingestors:
        explicit_classes.append(ConnectionEntitySyncWorkflow)
    if has_syncable_entities:
        explicit_classes.append(EntityInitialPushWorkflow)
    if has_correlation_expiry:
        explicit_classes.append(CorrelationExpirySweepWorkflow)
    discovered = discover_workflow_catalog(notification_workflows)
    if not explicit_classes:
        return discovered
    return WorkflowCatalog.from_workflows((*discovered.all_workflows(), *explicit_classes))


def build_cell_passthrough_modules(manifests: Sequence[ModuleManifest]) -> tuple[str, ...]:
    """Return deduplicated Temporal sandbox passthrough modules for platform + manifests."""
    ordered: list[str] = []
    seen: set[str] = set()
    has_platform_entity_sync = any(
        m.syncable_entity_factories or m.entity_ingestors_factory is not None for m in manifests
    )
    has_correlation_expiry = any(m.correlation_expiry_handlers for m in manifests)
    platform_passthrough: list[str] = list(NOTIFICATION_PASSTHROUGH_MODULES)
    if has_platform_entity_sync:
        platform_passthrough.extend(ENTITY_SYNC_PASSTHROUGH_MODULES)
    if has_correlation_expiry:
        platform_passthrough.extend(CORRELATION_EXPIRY_PASSTHROUGH_MODULES)
    for mod_name in (
        *platform_passthrough,
        *(m for manifest in manifests for m in manifest.passthrough_modules),
    ):
        clean = mod_name.strip()
        if clean and clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return tuple(ordered)


def build_cell_stream_triggers(
    manifests: Sequence[ModuleManifest],
    workflow_catalog: WorkflowCatalog,
    *,
    app_slug: str | None = None,
) -> Mapping[str, StreamTriggerSpec]:
    """Validate and index declarative stream triggers plus built-in platform DATA & sync triggers."""
    validated = dict(validate_stream_triggers_against_catalog(manifests, workflow_catalog))
    has_entity_ingestors = any(m.entity_ingestors_factory is not None for m in manifests)
    if has_entity_ingestors and PLATFORM_WEBHOOK_DATA_TRIGGER_NAME not in validated:
        validated[PLATFORM_WEBHOOK_DATA_TRIGGER_NAME] = build_platform_webhook_data_trigger(
            app_slug=app_slug
        )
    has_syncable_entities = any(m.syncable_entity_factories for m in manifests)
    if has_syncable_entities:
        for sync_trigger in build_platform_entity_sync_triggers(app_slug=app_slug):
            if sync_trigger.trigger_name not in validated:
                validated[sync_trigger.trigger_name] = sync_trigger
    for inbound_trigger in build_platform_inbound_stream_triggers(manifests, app_slug=app_slug):
        if inbound_trigger.trigger_name not in validated:
            validated[inbound_trigger.trigger_name] = inbound_trigger
    if validated and PLATFORM_AUDIT_ARCHIVER_TRIGGER_NAME not in validated:
        validated[PLATFORM_AUDIT_ARCHIVER_TRIGGER_NAME] = build_platform_audit_archiver_trigger(
            app_slug=app_slug
        )
    return MappingProxyType({k: validated[k] for k in sorted(validated)})


def default_cell_workflow_catalog(
    enabled_modules: Sequence[str] = (),
) -> WorkflowCatalog:
    """Discover workflows from built-in platform notification + requested enabled modules."""
    manifests = load_module_manifests(tuple(enabled_modules))
    worker_modules = resolve_worker_modules(manifests)
    return build_cell_workflow_catalog(worker_modules)


def default_cell_stream_triggers(
    enabled_modules: Sequence[str] = (),
) -> Mapping[str, StreamTriggerSpec]:
    """Validate and return declarative stream triggers for the requested enabled modules."""
    manifests = load_module_manifests(tuple(enabled_modules))
    worker_modules = resolve_worker_modules(manifests)
    wf_catalog = build_cell_workflow_catalog(worker_modules)
    return build_cell_stream_triggers(manifests, wf_catalog)
