"""Stream batch handler assembly for DIRECT_INGEST and Temporal-bridged StreamTriggerSpecs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from typing import cast

from temporalio.client import Client

from pubsub import BatchDisposition, BatchMessageHandler, ReceivedMessage
from runtime import StreamTriggerSpec
from runtime.loader import resolve_callable_ref
from runtime.worker import RuntimeContext
from temporal import (
    StreamCorrelationResolverPort,
    StreamDispatchMode,
    WorkflowTenantScopePort,
)
from worker.container import WorkerDependencies
from worker.ingress_runtime import build_inbound_stream_handler
from worker.stream_bridge import (
    TemporalStreamBridge,
    build_temporal_async_start_dispatcher,
    build_temporal_client_dispatcher,
    build_temporal_signal_dispatcher,
)
from worker.stream_tenancy import merge_batch_dispositions, partition_messages_by_tenant


def resolve_direct_stream_handler(
    spec: StreamTriggerSpec,
    *,
    runtime_context: RuntimeContext,
    bound_tenant_scope: Callable[[str], AbstractContextManager[None]] | None = None,
) -> BatchMessageHandler:
    """Resolve a declarative ``DIRECT_INGEST`` handler factory and apply tenant isolation."""
    if spec.inbound_handler_key is not None:
        inner_handler = build_inbound_stream_handler(spec.inbound_handler_key, ctx=runtime_context)
    else:
        if spec.direct_handler_factory is None:
            raise RuntimeError(
                f"DIRECT_INGEST trigger '{spec.trigger_name}' is missing direct_handler_factory."
            )
        factory_res = resolve_callable_ref(spec.direct_handler_factory)
        if factory_res.is_err:
            err = factory_res.unwrap_err()
            raise RuntimeError(
                f"Failed to load direct stream handler '{spec.direct_handler_factory}' for "
                f"trigger '{spec.trigger_name}': {err.message}"
            )
        factory_obj = factory_res.unwrap()
        if not callable(factory_obj):
            raise TypeError(
                f"Direct stream handler factory '{spec.direct_handler_factory}' is not callable."
            )
        built = factory_obj(runtime_context)
        if not callable(built):
            raise TypeError(
                f"Direct stream handler factory '{spec.direct_handler_factory}' must return a callable."
            )
        inner_handler = cast(BatchMessageHandler, built)
    if bound_tenant_scope is None:
        return inner_handler

    async def _tenant_isolated_handler(messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        grouped, rejected_overrides = partition_messages_by_tenant(spec, messages)
        per_tenant: list[tuple[Sequence[ReceivedMessage], BatchDisposition]] = []
        for tenant_id, tenant_msgs in grouped.items():
            with bound_tenant_scope(tenant_id):
                disposition = await inner_handler(tenant_msgs)
            per_tenant.append((tenant_msgs, disposition))
        return merge_batch_dispositions(messages, rejected_overrides, per_tenant)

    return _tenant_isolated_handler


def build_stream_batch_handler(
    spec: StreamTriggerSpec,
    *,
    temporal_client: Client | None,
    deps: WorkerDependencies | None,
    resolvers: Mapping[str, StreamCorrelationResolverPort],
    bound_tenant_scope: Callable[[str], AbstractContextManager[None]] | None,
    workflow_scope: WorkflowTenantScopePort | None,
) -> BatchMessageHandler:
    """Assemble the appropriate ``BatchMessageHandler`` for a single ``StreamTriggerSpec``."""
    if spec.dispatch_mode is StreamDispatchMode.DIRECT_INGEST:
        if deps is None or deps.runtime_context is None:
            raise RuntimeError(
                f"WorkerDependencies with runtime_context required for DIRECT_INGEST trigger '{spec.trigger_name}'."
            )
        return resolve_direct_stream_handler(
            spec,
            runtime_context=deps.runtime_context,
            bound_tenant_scope=bound_tenant_scope,
        )
    if temporal_client is None:
        raise RuntimeError(
            f"Temporal Client is required for {spec.dispatch_mode.value} trigger '{spec.trigger_name}'."
        )
    if spec.dispatch_mode is StreamDispatchMode.EXECUTE_SYNC:
        return TemporalStreamBridge(
            trigger=spec,
            dispatch_workflow=build_temporal_client_dispatcher(
                temporal_client, spec, workflow_scope=workflow_scope
            ),
            bound_tenant_scope=bound_tenant_scope,
            workflow_scope=workflow_scope,
        ).handle_batch
    if spec.dispatch_mode is StreamDispatchMode.START_ASYNC:
        if deps is None:
            raise RuntimeError("WorkerDependencies required for START_ASYNC triggers.")
        return TemporalStreamBridge(
            trigger=spec,
            start_workflow=build_temporal_async_start_dispatcher(
                temporal_client, spec, workflow_scope=workflow_scope
            ),
            raw_event_repo=deps.raw_event_repo,
            object_storage=deps.object_storage,
            bound_tenant_scope=bound_tenant_scope,
            workflow_scope=workflow_scope,
        ).handle_batch
    if deps is None:
        raise RuntimeError("WorkerDependencies required for SIGNAL_WORKFLOW triggers.")
    resolver = resolvers.get(spec.trigger_name.strip().lower())
    if resolver is None:
        raise RuntimeError(
            f"Missing StreamCorrelationResolverPort for trigger '{spec.trigger_name}'."
        )
    return TemporalStreamBridge(
        trigger=spec,
        signal_workflow=build_temporal_signal_dispatcher(temporal_client),
        raw_event_repo=deps.raw_event_repo,
        object_storage=deps.object_storage,
        correlation_resolver=resolver,
        bound_tenant_scope=bound_tenant_scope,
        workflow_scope=workflow_scope,
    ).handle_batch


__all__ = ["build_stream_batch_handler", "resolve_direct_stream_handler"]
