"""Declarative Layer-1 synthesizer building ApiModuleExtensions directly from ModuleManifest."""

from __future__ import annotations

from collections.abc import Callable

from entity_sync._enums import ENTITY_SYNC_WORKFLOW_ID_PREFIX
from http_api.correlation_resolver import PlatformCommandCorrelationResolver
from http_api.entity_engine import PlatformEntityCatalogService
from http_api.module_extensions import ApiHostContext, ApiModuleExtensions
from http_api.rule_resolvers import (
    RuleBasedDeliveryWorkflowIdResolver,
    RuleBasedWorkflowPresentationResolver,
)
from http_api.sqlalchemy_entity_store import SqlAlchemyGenericEntityStore
from replay import StageReplayProcessorPort
from runtime.entity_specs import WorkflowPrefixPresentationRule
from runtime.loader import resolve_callable_ref
from runtime.manifest import ModuleManifest
from runtime.read_model_contracts import ModuleProviderContext, ModuleReadModelProviders
from seedwork import CallableRef

_PLATFORM_ENTITY_SYNC_PRESENTATION_RULE = WorkflowPrefixPresentationRule(
    prefix=ENTITY_SYNC_WORKFLOW_ID_PREFIX,
    trigger_label="Entity Sync",
    target_template="Entity Sync · {suffix}",
    max_suffix_length=16,
)


def _resolve_required_callable(
    ref: CallableRef,
    *,
    manifest_name: str,
    field_name: str,
) -> object:
    res = resolve_callable_ref(ref)
    if res.is_err:
        raise RuntimeError(
            f"Failed to load {field_name} '{ref}' for '{manifest_name}': {res.unwrap_err().message}"
        )
    loaded = res.unwrap()
    if not callable(loaded):
        raise TypeError(
            f"{field_name} for '{manifest_name}' is not callable (got {type(loaded).__name__})."
        )
    return loaded


def has_declarative_api_extensions(manifest: ModuleManifest) -> bool:
    """Return True when a manifest declares any Layer-1 auto-wired API extension metadata."""
    return bool(
        manifest.api_providers_factory is not None
        or manifest.replay_processors_factory is not None
        or manifest.entity_table_specs
        or manifest.delivery_workflow_id_rules
        or manifest.workflow_presentation_rules
        or manifest.syncable_entity_factories
        or manifest.group_signal_names
    )


def build_declarative_extensions_factory(
    manifest: ModuleManifest,
) -> Callable[[ApiHostContext], ApiModuleExtensions] | None:
    """Resolve an ``ApiHostContext -> ApiModuleExtensions`` builder for one ``ModuleManifest``."""
    if not has_declarative_api_extensions(manifest):
        return None

    providers_factory = (
        _resolve_required_callable(
            manifest.api_providers_factory,
            manifest_name=manifest.name,
            field_name="api_providers_factory",
        )
        if manifest.api_providers_factory is not None
        else None
    )
    replay_factory = (
        _resolve_required_callable(
            manifest.replay_processors_factory,
            manifest_name=manifest.name,
            field_name="replay_processors_factory",
        )
        if manifest.replay_processors_factory is not None
        else None
    )
    tables_loader = (
        _resolve_required_callable(
            manifest.tables_loader,
            manifest_name=manifest.name,
            field_name="tables_loader",
        )
        if manifest.tables_loader is not None
        else None
    )

    def _build_extensions(ctx: ApiHostContext) -> ApiModuleExtensions:
        if callable(tables_loader):
            tables_loader()

        delivery_resolver = (
            RuleBasedDeliveryWorkflowIdResolver(manifest.delivery_workflow_id_rules)
            if manifest.delivery_workflow_id_rules
            else None
        )
        presentation_rules = list(manifest.workflow_presentation_rules)
        if manifest.syncable_entity_factories and not any(
            rule.prefix == ENTITY_SYNC_WORKFLOW_ID_PREFIX for rule in presentation_rules
        ):
            presentation_rules.append(_PLATFORM_ENTITY_SYNC_PRESENTATION_RULE)
        presentation_resolver = (
            RuleBasedWorkflowPresentationResolver(tuple(presentation_rules))
            if presentation_rules
            else None
        )
        cmd_resolver = (
            PlatformCommandCorrelationResolver(
                repository=ctx.correlation_repo,
                module_name=manifest.name,
                group_signal_names=manifest.group_signal_names,
            )
            if ctx.correlation_repo is not None and manifest.group_signal_names
            else None
        )

        providers = ModuleReadModelProviders()
        if callable(providers_factory):
            raw_providers = providers_factory(
                ModuleProviderContext(
                    db_provider=ctx.db_provider,
                    object_storage=ctx.object_storage,
                    connection_repo=ctx.connection_repo,
                    workflow_query=ctx.workflow_query,
                    replay_dispatcher=ctx.replay_dispatcher,
                    ingress_dispatcher=ctx.ingress_dispatcher,
                    delivery_workflow_id_resolver=delivery_resolver,
                    policy_repo=ctx.policy_repo,
                )
            )
            if not isinstance(raw_providers, ModuleReadModelProviders):
                raise TypeError(
                    f"api_providers_factory for '{manifest.name}' returned "
                    f"{type(raw_providers).__name__}, expected ModuleReadModelProviders."
                )
            providers = raw_providers

        entity_catalog_provider = (
            PlatformEntityCatalogService(
                specs=manifest.entity_table_specs,
                orphan_rules=manifest.orphan_check_rules,
                entity_store=SqlAlchemyGenericEntityStore(db_provider=ctx.db_provider),
                audit_store=ctx.platform_ops_store,
                connection_repo=ctx.connection_repo,
                custom_readers=providers.custom_entity_readers,
                lineage_resolver=providers.record_lineage_resolver,
            )
            if manifest.entity_table_specs and ctx.db_provider is not None
            else None
        )

        replay_processors: tuple[StageReplayProcessorPort, ...] = ()
        if callable(replay_factory):
            raw_procs = replay_factory(ctx)
            if isinstance(raw_procs, tuple):
                replay_processors = raw_procs

        return ApiModuleExtensions(
            command_correlation_resolver=cmd_resolver,
            pipeline_metrics_provider=providers.pipeline_metrics_provider,
            delivery_workflow_id_resolver=delivery_resolver,
            workflow_pipeline_enricher=providers.workflow_pipeline_enricher,
            workflow_presentation_resolver=presentation_resolver,
            entity_catalog_provider=entity_catalog_provider,
            health_overview_provider=providers.health_overview_provider,
            lineage_search_provider=providers.lineage_search_provider,
            replay_processors=replay_processors,
            module_state=providers.module_state,
            closers=providers.closers,
        )

    return _build_extensions


__all__ = [
    "build_declarative_extensions_factory",
    "has_declarative_api_extensions",
]
