"""Built-in Layer-1 worker runtime wiring for Platform Unified Ingress & Correlation Expiry."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace

from correlation import CorrelationExpiryActivities
from ingress import InboundPipelineRunner, InboundStreamBatchAdapter
from pubsub import BatchMessageHandler
from runtime import ModuleManifest, StreamTriggerSpec
from runtime.worker import (
    RuntimeContext,
    compose_correlation_expiry_handlers,
    compose_inbound_handlers,
)
from temporal import StreamDispatchMode


def build_platform_inbound_stream_triggers(
    manifests: Sequence[ModuleManifest],
    *,
    app_slug: str | None = None,
) -> tuple[StreamTriggerSpec, ...]:
    """Synthesize DIRECT_INGEST StreamTriggerSpecs for all InboundHandlerSpecs with stream topics."""
    clean_app = (app_slug or "").strip().lower()
    suffix = f"-{clean_app}" if clean_app and clean_app != "platform" else ""
    triggers: list[StreamTriggerSpec] = []
    for manifest in manifests:
        for spec in manifest.inbound_handlers:
            if (
                spec.stream_trigger_name is None
                or spec.stream_topic is None
                or spec.stream_consumer_group is None
            ):
                continue
            triggers.append(
                StreamTriggerSpec(
                    trigger_name=spec.stream_trigger_name,
                    topic=spec.stream_topic,
                    consumer_group=f"{spec.stream_consumer_group}{suffix}",
                    dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
                    inbound_handler_key=spec.handler_key,
                    max_batch_size=spec.max_batch_size,
                    max_batch_wait_ms=spec.max_batch_wait_ms,
                    max_batch_bytes=spec.max_batch_bytes,
                )
            )
    return tuple(triggers)


def build_inbound_stream_handler(
    handler_key: str,
    *,
    ctx: RuntimeContext,
) -> BatchMessageHandler:
    """Build a DIRECT_INGEST BatchMessageHandler for one registered InboundBindingConfig."""
    binding = ctx.inbound_handlers.get(handler_key.strip())
    if binding is None:
        raise RuntimeError(
            f"No inbound handler registered for key '{handler_key}' on RuntimeContext."
        )
    pipeline = InboundPipelineRunner(
        raw_event_repo=ctx.raw_event_repo,
        delivery_ledger_repo=ctx.delivery_ledger_repo,
        workflow_link_repo=ctx.workflow_link_repo,
        workflow_index_repo=ctx.workflow_index_repo,
        stream_audit_tap=ctx.stream_audit_tap,
        trace_record_link_repo=ctx.trace_record_link_repo,
        object_storage=ctx.object_storage,
        clock=ctx.clock,
    )
    return InboundStreamBatchAdapter(
        binding=binding,
        pipeline=pipeline,
        clock=ctx.clock,
    ).handle_batch


def wire_platform_ingress_runtime(
    manifests: Sequence[ModuleManifest],
    ctx: RuntimeContext,
) -> tuple[RuntimeContext, CorrelationExpiryActivities | None]:
    """Compose declarative inbound & correlation-expiry handlers and platform expiry activities."""
    inbound_handlers = compose_inbound_handlers(manifests, ctx)
    expiry_handlers = compose_correlation_expiry_handlers(manifests, ctx)
    updated_ctx = replace(
        ctx,
        inbound_handlers=inbound_handlers,
        correlation_expiry_handlers=expiry_handlers,
    )
    expiry_activities = (
        CorrelationExpiryActivities(
            workflow_link_repo=updated_ctx.workflow_link_repo,
            handlers=expiry_handlers,
            clock=updated_ctx.clock,
        )
        if expiry_handlers
        else None
    )
    return updated_ctx, expiry_activities


__all__ = [
    "build_inbound_stream_handler",
    "build_platform_inbound_stream_triggers",
    "wire_platform_ingress_runtime",
]
