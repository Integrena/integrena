"""Unit tests for Temporal worker pool assembly and OMS publisher resolution."""

from __future__ import annotations

import json
from pathlib import Path
from typing import cast

import pytest
from temporalio.client import Client

from config import RuntimeSettings
from connectors.runtime.webhook_push import ConnectionBackedWebhookPushTransport
from notification import AlertCategory, NotificationSeverity, notify
from seedwork import DomainError, Result
from temporal import WorkflowTaskQueue, WorkflowTenantScopePort
from worker.dependencies import build_worker_dependencies
from worker.notify_binding import bind_worker_notifier, resolve_worker_notification_context
from worker.runner import _build_temporal_workers, parse_worker_cli_args

from ._worker_test_fakes import (
    _PassThroughDeliveryExecutor,
    _RecordingHttpClient,
    _sample_outage_record,
    _StubConnectionRepo,
    build_recording_worker_factories,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_backed_oms_transport_fails_closed_when_no_active_oms_connection() -> None:
    transport = ConnectionBackedWebhookPushTransport(
        connection_repo=_StubConnectionRepo(()),
        http_client=_RecordingHttpClient(),
        delivery_executor=_PassThroughDeliveryExecutor(),
        connection_category="OMS",
        default_target_system="utility_oms",
        default_path="/oms/v1/outages",
        error_code_prefix="OMS",
        target_label="OMS",
        fallback_ack_prefix="oms",
    )
    sample = _sample_outage_record()
    res = await transport.post_payload(
        entity_type="meter_event",
        entity_id=sample.id,
        record_count=1,
        payload={"count": 1, "outages": [{"outageId": sample.id}]},
        idempotency_key="idem-1",
    )
    assert res.is_err
    assert res.unwrap_err().code == "OMS_CONNECTION_NOT_CONFIGURED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_platform_only_mode_skips_empty_batch_tier() -> None:
    factories, recorded = build_recording_worker_factories()
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://platform-only-worker",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert deps.module_bundles == ()
        workers, task_queues = _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=parse_worker_cli_args(["temporal", "--tier", "all"]),
            deps=deps,
        )
        assert len(workers) == 2
        assert task_queues == ["critical", "default"]
        assert recorded == [("critical", None), ("default", None)]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_all_tier_registers_all_queues(
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {
                        "endpoint_url": "https://itron.utility.internal/soap",
                        "max_rps": 10,
                    },
                    "landis_gyr": {
                        "base_url": "https://lg.utility.internal",
                        "max_rps": 100,
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-all-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    factories, recorded = build_recording_worker_factories()
    deps = await build_worker_dependencies(settings)
    try:
        opts = parse_worker_cli_args(["temporal", "--tier", "all"], environ={})
        workers, queues = _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert queues == ["critical", "default", "batch", "egress.itron", "egress.landis_gyr"]
        assert len(workers) == 5
        assert recorded == [
            ("critical", None),
            ("default", None),
            ("batch", None),
            ("egress.itron", 10.0),
            ("egress.landis_gyr", 100.0),
        ]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tier_arg", "expected_queue"),
    [
        ("critical", "critical"),
        ("default", "default"),
        ("batch", "batch"),
    ],
)
async def test_build_temporal_workers_single_tier_isolates_queue(
    tier_arg: str,
    expected_queue: str,
) -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://single-tier-test",
        }
    )
    factories, recorded = build_recording_worker_factories()
    deps = await build_worker_dependencies(settings)
    try:
        opts = parse_worker_cli_args(["temporal", "--tier", tier_arg], environ={})
        workers, queues = _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert queues == [expected_queue]
        assert len(workers) == 1
        assert recorded == [(expected_queue, None)]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_egress_cli_max_rps_overrides_manifest(
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {
                        "endpoint_url": "https://itron.utility.internal/soap",
                        "max_rps": 10,
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://egress-override-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    factories, recorded = build_recording_worker_factories()
    deps = await build_worker_dependencies(settings)
    try:
        opts_manifest = parse_worker_cli_args(["temporal", "--egress", "itron"], environ={})
        _, queues_manifest = _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=opts_manifest,
            deps=deps,
        )
        opts_override = parse_worker_cli_args(
            ["temporal", "--egress", "itron", "--max-rps", "42"],
            environ={},
        )
        _, queues_override = _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=opts_override,
            deps=deps,
        )
        assert queues_manifest == ["egress.itron"]
        assert queues_override == ["egress.itron"]
        assert recorded == [("egress.itron", 10.0), ("egress.itron", 42.0)]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_temporal_workers_all_tier_includes_no_max_rps_hes_excludes_mdm(
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {"endpoint_url": "https://itron.utility.internal/soap"},
                    "landis_gyr": {"base_url": "https://lg.utility.internal", "max_rps": 12},
                },
                "mdm": {
                    "oracle_mdm": {
                        "endpoint_url": "https://mdm.utility.internal/api",
                        "max_rps": 30,
                    }
                },
                "erp": {
                    "sap_isu": {
                        "base_url": "https://sap.utility.internal/api",
                        "max_rps": 8,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://hes-no-rps-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    factories, recorded = build_recording_worker_factories()
    deps = await build_worker_dependencies(settings)
    try:
        assert deps.static_egress_slugs == ("itron", "landis_gyr")
        opts = parse_worker_cli_args(["temporal", "--tier", "all"], environ={})
        _, queues = _build_temporal_workers(
            factories=factories,
            client=cast("Client", object()),
            settings=settings,
            options=opts,
            deps=deps,
        )
        assert queues == ["critical", "default", "batch", "egress.itron", "egress.landis_gyr"]
        assert ("egress.itron", None) in recorded
        assert ("egress.landis_gyr", 12.0) in recorded
        assert all(not q.startswith("egress.oracle_mdm") for q in queues)
        assert all(not q.startswith("egress.sap_isu") for q in queues)
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_bind_worker_notifier_dispatches_with_tenant_scope() -> None:
    started: list[tuple[str, str, str]] = []

    class _FakeClient:
        async def start_workflow(
            self,
            workflow: str,
            arg: object,
            *,
            id: str,
            task_queue: str,
            id_reuse_policy: object,
            rpc_timeout: object = None,
        ) -> object:
            _ = (arg, id_reuse_policy, rpc_timeout)
            started.append((workflow, id, task_queue))
            return object()

    class _TenantScope(WorkflowTenantScopePort):
        def format_workflow_id(self, raw_id: str) -> Result[str, DomainError]:
            return Result.ok(f"ten_alpha:{raw_id}")

        def format_schedule_id(self, raw_id: str) -> Result[str, DomainError]:
            return Result.ok(f"ten_alpha:{raw_id}")

        def strip_tenant_prefix(self, scoped_id: str) -> str:
            return scoped_id.removeprefix("ten_alpha:")

        def assert_owned_id(self, scoped_id: str) -> Result[str, DomainError]:
            return Result.ok(scoped_id)

        def scope_visibility_query(self, user_query: str = "") -> Result[str, DomainError]:
            return Result.ok(user_query)

    ctx = resolve_worker_notification_context()
    assert ctx.source_service == "worker"
    assert ctx.in_deterministic_workflow is False

    with bind_worker_notifier(
        temporal_client=cast("Client", _FakeClient()),
        workflow_scope=_TenantScope(),
    ):
        await notify(
            event_type="energy.outage.escalated",
            title="Feeder F1 outage",
            message="10 meters offline",
            severity=NotificationSeverity.CRITICAL,
            category=AlertCategory.OUTAGE,
            details={"feeder": "F1", "tenant_id": "must-strip"},
        )
    assert len(started) == 1
    assert started[0][1].startswith("ten_alpha:ntf-")
    assert started[0][2] == WorkflowTaskQueue.CRITICAL.value
