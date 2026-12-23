"""Unit tests verifying RuntimeSettings concurrency knobs flow into Temporal worker pools."""

from __future__ import annotations

import inspect
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.worker import Worker

from config import RuntimeSettings
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.replay.activities import ReplayActivities
from temporal import build_batch_worker, build_critical_worker, build_default_worker
from worker.dependencies import build_worker_dependencies
from worker.runner import (
    TemporalWorkerFactories,
    _build_temporal_workers,
    parse_worker_cli_args,
)
from worker.temporal_runner import TierWorkerBuilderPort


@pytest.mark.unit
def test_pool_builders_expose_oci_default_concurrency_ceilings() -> None:
    assert (
        inspect.signature(build_critical_worker).parameters["max_concurrent_activities"].default
        == 16
    )
    assert (
        inspect.signature(build_default_worker).parameters["max_concurrent_activities"].default
        == 32
    )
    assert (
        inspect.signature(build_batch_worker).parameters["max_concurrent_activities"].default == 4
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_forwards_settings_concurrency_limits() -> None:
    captured: dict[str, int] = {}

    def _capture(tier_name: str) -> TierWorkerBuilderPort:
        def _builder(**kwargs: object) -> Worker:
            raw = kwargs.get("max_concurrent_activities")
            assert isinstance(raw, int)
            captured[tier_name] = raw
            return cast("Worker", object())

        return _builder

    def _egress(**_kwargs: object) -> Worker:
        return cast("Worker", object())

    factories = TemporalWorkerFactories(
        critical=_capture("critical"),
        default=_capture("default"),
        batch=_capture("batch"),
        egress=_egress,
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://concurrency-di-test",
            "INTEGRENA_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES": "6",
            "INTEGRENA_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES": "14",
            "INTEGRENA_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES": "2",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        opts = parse_worker_cli_args(["temporal", "--tier", "all"], environ={})
        _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert captured == {"critical": 6, "default": 14, "batch": 2}
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_wires_vee_memory_budget_into_energy_activities() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://vee-budget-di-test",
            "INTEGRENA_VEE_MAX_DECODED_TABLE_BYTES": "67108864",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        handlers = deps.all_activity_handlers()
        mdm_acts = [h for h in handlers if isinstance(h, MdmExtractActivities)]
        replay_acts = [h for h in handlers if isinstance(h, ReplayActivities)]
        assert len(mdm_acts) == 1
        assert len(replay_acts) == 1
        assert mdm_acts[0]._max_decoded_table_bytes == 67_108_864
        assert replay_acts[0]._max_decoded_table_bytes == 67_108_864
    finally:
        await deps.aclose()
