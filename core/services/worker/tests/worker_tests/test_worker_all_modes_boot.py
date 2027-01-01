"""Fail-closed Worker & Stream boot certification across all tiers and DIRECT_INGEST triggers."""

from __future__ import annotations

import inspect

import pytest

from config import RuntimeSettings
from pubsub.domain import BatchDisposition
from temporal import (
    ActivityQueueTarget,
    StreamDispatchMode,
    WorkflowTaskQueue,
    collect_activities_for_tier,
)
from worker._stream_direct_dispatch import resolve_direct_stream_handler
from worker.dependencies import build_worker_dependencies


@pytest.mark.unit
@pytest.mark.asyncio
async def test_all_direct_ingest_stream_triggers_resolve_to_async_batch_handlers() -> None:
    """Guarantee every registered DIRECT_INGEST trigger boots cleanly in worker --mode stream."""
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://stream-boot-cert",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert deps.runtime_context is not None
        direct_specs = [
            spec
            for spec in deps.stream_triggers.values()
            if spec.dispatch_mode is StreamDispatchMode.DIRECT_INGEST
        ]
        assert len(direct_specs) >= 3
        for spec in direct_specs:
            handler = resolve_direct_stream_handler(spec, runtime_context=deps.runtime_context)
            assert callable(handler), f"{spec.trigger_name} factory did not return a callable"
            assert inspect.iscoroutinefunction(handler), (
                f"{spec.trigger_name} handler must be an async BatchMessageHandler"
            )
            disp = await handler(())
            assert isinstance(disp, BatchDisposition)
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_all_temporal_worker_tiers_validate_required_activities_at_boot() -> None:
    """Guarantee CRITICAL, DEFAULT, BATCH, and EGRESS worker tiers pass fail-closed boot checks."""
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-boot-cert",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        handlers = deps.all_activity_handlers()
        for tier, target in (
            (WorkflowTaskQueue.CRITICAL, ActivityQueueTarget.CRITICAL),
            (WorkflowTaskQueue.DEFAULT, ActivityQueueTarget.DEFAULT),
            (WorkflowTaskQueue.BATCH, ActivityQueueTarget.BATCH),
        ):
            activities = collect_activities_for_tier(handlers, target)
            deps.workflow_catalog.validate_activities_for_tier(tier, activities)
        egress_activities = collect_activities_for_tier(handlers, ActivityQueueTarget.EGRESS)
        assert len(egress_activities) >= 1
    finally:
        await deps.aclose()
