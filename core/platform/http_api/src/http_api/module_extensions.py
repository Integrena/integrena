"""Strongly-typed API host context and fail-closed module runtime extension composer."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from audit import RawEventAuditQueryPort, RawEventAuditRepositoryPort
from config import RuntimeSettings
from connections import ConnectionRepositoryPort
from correlation import CorrelationRepositoryPort
from database import SessionProviderPort
from http_api.composites import (
    CompositeCommandCorrelationResolver,
    CompositeDeliveryWorkflowIdResolver,
    CompositeWorkflowRunPresentationResolver,
)
from http_api.entity_ports import EntityCatalogProviderPort
from http_api.extension_ports import (
    CommandCorrelationResolverPort,
    DeliveryWorkflowIdResolverPort,
    WorkflowRunPresentationResolverPort,
)
from http_api.ports import (
    IngressTemporalDispatcherPort,
    PlatformOpsStorePort,
    ReplayWorkflowDispatcherPort,
    TemporalWorkflowQueryPort,
    WorkflowOperationsPort,
)
from policies import PolicyRepositoryPort
from replay import RawEventReplayDispatcherPort, ReplayStage, StageReplayProcessorPort
from storage import ObjectStoragePort

_EMPTY_MODULE_STATE: Mapping[str, object] = MappingProxyType({})


@dataclass(frozen=True)
class ApiHostContext:
    """Layer-1 infrastructure & ports passed to module API extension factories."""

    settings: RuntimeSettings
    db_provider: SessionProviderPort | None = None
    platform_ops_store: PlatformOpsStorePort | None = None
    object_storage: ObjectStoragePort | None = None
    workflow_query: TemporalWorkflowQueryPort | None = None
    workflow_ops: WorkflowOperationsPort | None = None
    replay_dispatcher: ReplayWorkflowDispatcherPort | None = None
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    correlation_repo: CorrelationRepositoryPort | None = None
    raw_event_repo: RawEventAuditRepositoryPort | None = None
    raw_event_query: RawEventAuditQueryPort | None = None
    raw_event_replayer: RawEventReplayDispatcherPort | None = None
    policy_repo: PolicyRepositoryPort | None = None


@dataclass(frozen=True)
class ApiModuleExtensions:
    """Runtime ports, replay processors, module state, and LIFO closers returned by modules."""

    command_correlation_resolver: CommandCorrelationResolverPort | None = None
    delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None
    workflow_presentation_resolver: WorkflowRunPresentationResolverPort | None = None
    entity_catalog_provider: EntityCatalogProviderPort | None = None
    replay_processors: tuple[StageReplayProcessorPort, ...] = ()
    module_state: Mapping[str, object] = _EMPTY_MODULE_STATE
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()


def compose_api_module_extensions(
    extensions_by_module: Sequence[tuple[str, ApiModuleExtensions]],
) -> ApiModuleExtensions:
    """Compose module runtime extensions with fail-closed stage and state conflict checks."""
    cmd_resolvers: list[CommandCorrelationResolverPort] = []
    delivery_resolvers: list[DeliveryWorkflowIdResolverPort] = []
    wf_presenters: list[WorkflowRunPresentationResolverPort] = []
    entity_catalog_provider: EntityCatalogProviderPort | None = None
    entity_catalog_owner: str | None = None
    replay_processors: list[StageReplayProcessorPort] = []
    seen_stages: dict[ReplayStage, str] = {}
    module_state: dict[str, object] = {}
    state_owners: dict[str, str] = {}
    closers: list[tuple[str, Callable[[], Awaitable[None]]]] = []

    seen_modules: set[str] = set()
    for module_name, ext in extensions_by_module:
        clean_module = module_name.strip().lower()
        if not clean_module:
            raise ValueError("Module name must be non-empty when composing runtime extensions.")
        if clean_module in seen_modules:
            raise ValueError(f"Duplicate ApiModuleExtensions for '{clean_module}'.")
        seen_modules.add(clean_module)
        if ext.command_correlation_resolver is not None:
            cmd_resolvers.append(ext.command_correlation_resolver)
        if ext.delivery_workflow_id_resolver is not None:
            delivery_resolvers.append(ext.delivery_workflow_id_resolver)
        if ext.workflow_presentation_resolver is not None:
            wf_presenters.append(ext.workflow_presentation_resolver)
        if ext.entity_catalog_provider is not None:
            if entity_catalog_owner is not None:
                raise ValueError(
                    f"Duplicate entity_catalog_provider claimed by both "
                    f"'{entity_catalog_owner}' and '{clean_module}'."
                )
            entity_catalog_provider = ext.entity_catalog_provider
            entity_catalog_owner = clean_module
        for processor in ext.replay_processors:
            if processor.stage in seen_stages:
                raise ValueError(
                    f"Duplicate replay processor for stage '{processor.stage.value}' "
                    f"(already registered by module '{seen_stages[processor.stage]}', "
                    f"conflicting module '{clean_module}')."
                )
            seen_stages[processor.stage] = clean_module
            replay_processors.append(processor)
        for key, value in ext.module_state.items():
            clean_key = key.strip().lower()
            if not clean_key:
                raise ValueError(f"Module '{clean_module}' registered an empty module_state key.")
            if clean_key in state_owners:
                raise ValueError(
                    f"Duplicate module_state key '{clean_key}' claimed by both "
                    f"'{state_owners[clean_key]}' and '{clean_module}'."
                )
            state_owners[clean_key] = clean_module
            module_state[clean_key] = value
        closers.extend(ext.closers)

    return ApiModuleExtensions(
        command_correlation_resolver=(
            cmd_resolvers[0]
            if len(cmd_resolvers) == 1
            else CompositeCommandCorrelationResolver(cmd_resolvers)
            if cmd_resolvers
            else None
        ),
        delivery_workflow_id_resolver=(
            delivery_resolvers[0]
            if len(delivery_resolvers) == 1
            else CompositeDeliveryWorkflowIdResolver(delivery_resolvers)
            if delivery_resolvers
            else None
        ),
        workflow_presentation_resolver=(
            wf_presenters[0]
            if len(wf_presenters) == 1
            else CompositeWorkflowRunPresentationResolver(wf_presenters)
            if wf_presenters
            else None
        ),
        entity_catalog_provider=entity_catalog_provider,
        replay_processors=tuple(replay_processors),
        module_state=MappingProxyType(module_state),
        closers=tuple(closers),
    )


__all__ = [
    "ApiHostContext",
    "ApiModuleExtensions",
    "compose_api_module_extensions",
]
