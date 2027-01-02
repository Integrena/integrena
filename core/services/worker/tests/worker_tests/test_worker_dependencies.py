"""Unit tests for WorkerDependencies assembly, lifecycle teardown, and egress discovery."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    DatabaseProviderConnectionRepository,
)
from connectors.runtime.webhook_push import (
    ConnectionBackedWebhookPushTransport,
    resolve_webhook_endpoint,
)
from energy.domain.catalog import (
    ENERGY_OMS_DEFAULT_VENDOR,
    ENERGY_OMS_INCIDENTS_PATH,
    ENERGY_OMS_PATH_CONFIG_KEY,
    ENERGY_OMS_VENDOR_PATHS,
    OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from energy.domain.models import EnergyConnectionCategory
from storage.adapters import ObstoreObjectStorage
from temporal import StreamDispatchMode
from worker.catalog import default_cell_stream_triggers
from worker.dependencies import build_worker_dependencies
from worker.runner import run_until_shutdown

from ._worker_test_fakes import (
    _make_stub_worker_module,
    _PassThroughDeliveryExecutor,
    _RecordingHttpClient,
    _sample_outage_record,
    _StubConnectionRepo,
    _StubSecretProvider,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_constructs_valid_adapters() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://worker-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert isinstance(deps.object_storage, ObstoreObjectStorage)
        assert deps.object_storage.base_uri == "memory://worker-test"
        assert len(deps.module_bundles) == 1
        assert deps.module_bundles[0].module_name == "energy"
        assert len(deps.all_activity_handlers()) >= 8
        trigger_spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
        assert trigger_spec is not None
        assert trigger_spec.dispatch_mode is StreamDispatchMode.DIRECT_INGEST
        assert trigger_spec.workflow_type_name is None
        assert trigger_spec.inbound_handler_key == OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_until_shutdown_exits_when_runner_completes() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    ran = False

    async def _runner(shutdown_event: asyncio.Event) -> None:
        nonlocal ran
        ran = True
        assert not shutdown_event.is_set()

    await run_until_shutdown(_runner, role_name="test-worker", settings=settings)
    assert ran is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_reads_manifest_from_cell_settings(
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
                },
            }
        ),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://settings-manifest-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file),
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        assert len(deps.module_bundles) == 1
        assert deps.module_bundles[0].module_name == "energy"
        assert deps.egress_rate_limits["itron"] == 10.0
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_discover_egress_slugs_returns_valid_active_hes_only() -> None:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://egress-discover-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        stub_conns = (
            ConnectionSpec(
                id="ig_con_hes_ok",
                slug="lg-hes",
                name="Landis+Gyr",
                category=EnergyConnectionCategory.HES,
                vendor="landis_gyr",
                protocol=ConnectionProtocol.REST,
                endpoint_url="http://127.0.0.1:9101",
                auth_type=ConnectionAuthType.NONE,
                status=ConnectionStatus.ACTIVE,
                created_at_utc=now,
                updated_at_utc=now,
            ),
            ConnectionSpec(
                id="ig_con_hes_bad",
                slug="bad-hes",
                name="Bad Vendor",
                category=EnergyConnectionCategory.HES,
                vendor="bad vendor!!",
                protocol=ConnectionProtocol.REST,
                endpoint_url="http://127.0.0.1:9102",
                auth_type=ConnectionAuthType.NONE,
                status=ConnectionStatus.ACTIVE,
                created_at_utc=now,
                updated_at_utc=now,
            ),
            ConnectionSpec(
                id="ig_con_mdm_skip",
                slug="oracle-mdm",
                name="Oracle MDM",
                category=EnergyConnectionCategory.MDM,
                vendor="oracle_mdm",
                protocol=ConnectionProtocol.REST,
                endpoint_url="http://127.0.0.1:9103",
                auth_type=ConnectionAuthType.NONE,
                status=ConnectionStatus.ACTIVE,
                created_at_utc=now,
                updated_at_utc=now,
            ),
        )
        deps.connection_repo = cast(
            "DatabaseProviderConnectionRepository",
            _StubConnectionRepo(stub_conns),
        )
        slugs = await deps.discover_egress_slugs()
        assert slugs == ("landis_gyr",)
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_closes_prior_bundles_on_partial_init_error() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://partial-init-test",
        }
    )
    first = _make_stub_worker_module("first", close_log=closed)
    second = _make_stub_worker_module("second", fail_build=True)
    with pytest.raises(RuntimeError, match="boom in second"):
        await build_worker_dependencies(settings, worker_modules=(first, second))
    assert closed == ["first"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_worker_dependencies_rejects_invalid_manifest_egress_rate_limit(
    tmp_path: Path,
) -> None:
    bad_manifest = tmp_path / "bad_rate.json"
    bad_manifest.write_text(
        json.dumps({"hes": {"itron": {"endpoint_url": "https://itron.local/soap", "max_rps": -5}}}),
        encoding="utf-8",
    )
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://invalid-rps-test",
            "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(bad_manifest),
        }
    )
    with pytest.raises(ValueError, match="max_rps"):
        await build_worker_dependencies(settings)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_aclose_completes_platform_cleanup_on_cancelled_bundle() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://cancel-close-test",
        }
    )
    first = _make_stub_worker_module("first", close_log=closed)
    cancelling = _make_stub_worker_module(
        "cancelling",
        close_log=closed,
        close_exc=asyncio.CancelledError(),
    )
    deps = await build_worker_dependencies(settings, worker_modules=(first, cancelling))
    with pytest.raises(asyncio.CancelledError):
        await deps.aclose()
    assert closed == ["cancelling", "first"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_dependencies_aclose_completes_lifo_cleanup_on_keyboard_interrupt() -> None:
    closed: list[str] = []
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://kb-interrupt-close",
        }
    )
    first = _make_stub_worker_module("first", close_log=closed)
    interrupting = _make_stub_worker_module(
        "interrupting",
        close_log=closed,
        close_exc=KeyboardInterrupt(),
    )
    deps = await build_worker_dependencies(settings, worker_modules=(first, interrupting))
    with pytest.raises(KeyboardInterrupt):
        await deps.aclose()
    assert closed == ["interrupting", "first"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_backed_oms_transport_resolves_active_connection_api_key() -> None:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    oms_conn = ConnectionSpec(
        id="ig_con_oms_1",
        slug="utility-oms",
        name="Utility OMS",
        category=EnergyConnectionCategory.OMS,
        vendor="utility_oms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/oms/core",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="oms_api_key",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )
    http = _RecordingHttpClient()
    transport = ConnectionBackedWebhookPushTransport(
        connection_repo=_StubConnectionRepo((oms_conn,)),
        http_client=http,
        delivery_executor=_PassThroughDeliveryExecutor(),
        connection_category=EnergyConnectionCategory.OMS.value,
        default_target_system=ENERGY_OMS_DEFAULT_VENDOR,
        default_path=ENERGY_OMS_INCIDENTS_PATH,
        path_config_key=ENERGY_OMS_PATH_CONFIG_KEY,
        vendor_paths=ENERGY_OMS_VENDOR_PATHS,
        error_code_prefix="OMS",
        target_label="OMS",
        fallback_ack_prefix="oms",
        secret_provider=_StubSecretProvider({"oms_api_key": "secret-oms-token"}),
    )
    sample = _sample_outage_record()
    res = await transport.post_payload(
        entity_type="meter_event",
        entity_id=sample.id,
        record_count=1,
        payload={"count": 1, "outages": [{"outageId": sample.id}]},
        idempotency_key="idem-2",
    )
    assert res.is_ok
    assert res.unwrap().external_ack_id == "OMS-ACK-001"
    assert len(http.calls) == 1
    method, url, headers = http.calls[0]
    assert method == "POST"
    assert url == resolve_webhook_endpoint(
        "http://127.0.0.1:9100/oms/core", default_path=ENERGY_OMS_INCIDENTS_PATH
    )
    assert url == "http://127.0.0.1:9100/oms/core/oms/v1/outages"
    assert headers["X-API-Key"] == "secret-oms-token"
