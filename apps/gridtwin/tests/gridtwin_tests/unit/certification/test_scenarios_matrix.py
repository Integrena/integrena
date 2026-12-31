"""Unit tests for all-scenario certification profiles, bootstrappers, and error boundaries."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from gridtwin.certification.cli import _build_scenario_check_specs, parse_args, run_check_safe
from gridtwin.certification.client import (
    SAP_WEBHOOK_SECRET_REF,
    SAP_WEBHOOK_SLUG,
    CertificationConfig,
    LiveCellClient,
)
from gridtwin.certification.models import CertificationProfile, FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    CIS_COMPONENT_ID,
    CIS_MOUNT_PATH,
    EAM_COMPONENT_ID,
    HEALTH_PROFILE_DEGRADED,
    HEALTH_PROFILE_HEALTHY,
    MDM_COMPONENT_ID,
    ORACLE_MDM_CONNECTION_SLUG,
    REMOTE_DISCONNECT_EVENT_NAME,
    REMOTE_DISCONNECT_WORKFLOW_TYPE,
    dispatch_signed_remote_disconnect_ingress,
    ensure_oracle_mdm_connection,
    ensure_remote_disconnect_webhook_route,
    fetch_oracle_mdm_batch_count,
    fetch_workflow_detail,
    gridtwin_admin_headers,
    set_gridtwin_health_profile,
    tick_gridtwin_component,
    tick_until_records_past_cursor,
)

_FIXED_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


def _make_cell(
    handler: httpx.MockTransport,
    *,
    secrets_dir: Path | None = None,
    admin_token: str = "gt-token",
) -> LiveCellClient:
    cfg = CertificationConfig(
        api_base_url="http://api.test",
        gridtwin_base_url="http://gridtwin.test",
        keycloak_token_url="http://kc.test/token",
        gridtwin_admin_token=admin_token,
        secrets_dirs=(secrets_dir,) if secrets_dir is not None else (),
    )
    return LiveCellClient(cfg, http_client=httpx.AsyncClient(transport=handler))


@pytest.mark.unit
def test_scenarios_profile_cli_argument_parses_cleanly() -> None:
    args = parse_args(["--profile", "scenarios"])
    assert args.profile == CertificationProfile.SCENARIOS.value
    assert FlowCategory.ALL_SCENARIOS.value == "ALL_SCENARIOS"


@pytest.mark.unit
def test_scenario_check_specs_register_all_seven_checks() -> None:
    cell = LiveCellClient(CertificationConfig())
    specs = _build_scenario_check_specs(cell)
    assert [spec[0] for spec in specs] == [
        "SCEN-01",
        "SCEN-02",
        "SCEN-03",
        "SCEN-04",
        "SCEN-05",
        "SCEN-06",
        "SCEN-07",
    ]


@pytest.mark.unit
def test_gridtwin_admin_headers_omits_auth_when_token_blank() -> None:
    blank_cell = LiveCellClient(CertificationConfig(gridtwin_admin_token="   "))
    assert gridtwin_admin_headers(blank_cell) == {}

    auth_cell = LiveCellClient(CertificationConfig(gridtwin_admin_token="gt-secret-token"))
    assert gridtwin_admin_headers(auth_cell) == {"Authorization": "Bearer gt-secret-token"}


@pytest.mark.unit
def test_scenario_bootstrap_constants_match_canonical_gridtwin_contracts() -> None:
    assert ORACLE_MDM_CONNECTION_SLUG == "gridtwin-oracle-mdm"
    assert REMOTE_DISCONNECT_EVENT_NAME == "meter.remote_disconnect"
    assert REMOTE_DISCONNECT_WORKFLOW_TYPE == "energy.RemoteDisconnectBatchWorkflow"
    assert CIS_COMPONENT_ID == "cis_sap_isu"
    assert EAM_COMPONENT_ID == "eam_maximo"
    assert MDM_COMPONENT_ID == "mdm_oracle"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_check_safe_converts_unexpected_error_into_failed_result() -> None:
    async def _boom() -> SlaCheckResult:
        raise TimeoutError("workflow timed out with Bearer secret-token-123")

    res = await run_check_safe(
        check_id="SCEN-99",
        name="Synthetic Timeout Probe",
        category=FlowCategory.ALL_SCENARIOS,
        sla_ms=1_000.0,
        runner=_boom,
    )
    assert res.passed is False
    assert res.check_id == "SCEN-99"
    assert "TimeoutError" in res.summary
    assert "secret-token-123" not in res.summary


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_check_safe_propagates_cancellation() -> None:
    async def _cancel() -> SlaCheckResult:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await run_check_safe(
            check_id="SCEN-98",
            name="Cancellation Probe",
            category=FlowCategory.ALL_SCENARIOS,
            sla_ms=1_000.0,
            runner=_cancel,
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_gridtwin_control_helpers_advance_cursor() -> None:
    tick_calls = 0

    def _handle(req: httpx.Request) -> httpx.Response:
        nonlocal tick_calls
        path = req.url.path
        if req.method == "PATCH" and path == f"/twin/components/{CIS_COMPONENT_ID}":
            return httpx.Response(200, json={"health_profile": HEALTH_PROFILE_DEGRADED})
        if req.method == "POST" and path == f"/twin/components/{CIS_COMPONENT_ID}/tick":
            tick_calls += 1
            return httpx.Response(200, json={"emitted_count": 5})
        if req.method == "GET" and path == f"{CIS_MOUNT_PATH}/discovery/entities/ServiceOrders":
            records = [{"external_order_id": "SO-1"}] if tick_calls >= 2 else []
            return httpx.Response(200, json={"records": records})
        if req.method == "GET" and path == "/mdm/oracle/twin/stats":
            return httpx.Response(200, json={"batches": 7})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle))
    try:
        assert (
            await set_gridtwin_health_profile(
                cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_DEGRADED
            )
            == 200
        )
        assert await tick_gridtwin_component(cell, component_id=CIS_COMPONENT_ID) == 200
        await tick_until_records_past_cursor(
            cell,
            component_id=CIS_COMPONENT_ID,
            mount_path=CIS_MOUNT_PATH,
            entity_name="ServiceOrders",
            cursor="eyJvIjoxMDB9",
            max_ticks=5,
        )
        assert tick_calls == 2
        assert await fetch_oracle_mdm_batch_count(cell) == 7
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_fetch_oracle_mdm_batch_count_returns_zero_on_non_200() -> None:
    cell = _make_cell(httpx.MockTransport(lambda _req: httpx.Response(503)))
    try:
        assert await fetch_oracle_mdm_batch_count(cell) == 0
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ensure_oracle_mdm_connection_creates_missing_connection() -> None:
    created = False

    def _handle(req: httpx.Request) -> httpx.Response:
        nonlocal created
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok-admin"})
        if req.method == "GET" and req.url.path == "/api/v1/connections":
            return httpx.Response(200, json={"items": []})
        if req.method == "POST" and req.url.path == "/api/v1/connections":
            created = True
            return httpx.Response(201, json={"id": "ig_con_mdm_new"})
        if req.method == "POST" and req.url.path == "/api/v1/connections/ig_con_mdm_new/test":
            return httpx.Response(200, json={"status": HEALTH_PROFILE_HEALTHY})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle))
    try:
        conn_id, status = await ensure_oracle_mdm_connection(cell)
        assert created is True
        assert conn_id == "ig_con_mdm_new"
        assert status == HEALTH_PROFILE_HEALTHY
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ensure_oracle_mdm_connection_reuses_existing_active_connection() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok-admin"})
        if req.method == "GET" and req.url.path == "/api/v1/connections":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "connection": {
                                "id": "ig_con_mdm_existing",
                                "category": "MDM",
                                "vendor": "oracle_mdm",
                                "status": "ACTIVE",
                            }
                        }
                    ]
                },
            )
        if req.method == "POST" and req.url.path == "/api/v1/connections/ig_con_mdm_existing/test":
            return httpx.Response(200, json={"status": HEALTH_PROFILE_HEALTHY})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle))
    try:
        conn_id, status = await ensure_oracle_mdm_connection(cell)
        assert conn_id == "ig_con_mdm_existing"
        assert status == HEALTH_PROFILE_HEALTHY
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_signed_remote_disconnect_ingress_creates_route_then_posts(tmp_path: Path) -> None:
    (tmp_path / SAP_WEBHOOK_SECRET_REF).write_text("unit-hmac-secret", encoding="utf-8")
    route_created = False
    seen_event_header = ""

    def _handle(req: httpx.Request) -> httpx.Response:
        nonlocal route_created, seen_event_header
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok-admin"})
        if req.method == "GET" and req.url.path == "/api/v1/webhook-endpoints":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "ig_whk_sap",
                            "endpoint_slug": SAP_WEBHOOK_SLUG,
                            "event_routes": [],
                        }
                    ]
                },
            )
        if req.method == "POST" and req.url.path == "/api/v1/webhook-endpoints/ig_whk_sap/routes":
            route_created = True
            return httpx.Response(201, json={"id": "ig_rte_1"})
        if req.method == "POST" and req.url.path == f"/api/v1/ingress/{SAP_WEBHOOK_SLUG}":
            seen_event_header = req.headers.get("X-Event-Type", "")
            payload = json.loads(req.content.decode("utf-8"))
            assert payload["batch_id"] == "BATCH-UNIT-1"
            return httpx.Response(
                202,
                json={
                    "raw_event_id": "ig_raw_1",
                    "trace_id": "ig_trc_1",
                    "workflow_id": "cmd:gridtwin-sap-isu-realtime:abc",
                },
            )
        if req.method == "GET" and req.url.path == "/api/v1/workflows/cmd:1":
            return httpx.Response(200, json={"workflow_id": "cmd:1"})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle), secrets_dir=tmp_path)
    try:
        status, body = await dispatch_signed_remote_disconnect_ingress(
            cell,
            batch_id="BATCH-UNIT-1",
            meter_serial="ZON-4200001",
            policy_key="credit_disconnect_default",
            clock=lambda: _FIXED_NOW,
        )
        assert route_created is True
        assert status == 202
        assert seen_event_header == REMOTE_DISCONNECT_EVENT_NAME
        assert body["trace_id"] == "ig_trc_1"

        det = await fetch_workflow_detail(cell, workflow_id="cmd:1", hdr={"Authorization": "B"})
        assert det == {"workflow_id": "cmd:1"}
        missing = await fetch_workflow_detail(cell, workflow_id="missing", hdr={})
        assert missing is None
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ensure_remote_disconnect_route_raises_when_endpoint_missing() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok-admin"})
        if req.method == "GET" and req.url.path == "/api/v1/webhook-endpoints":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle))
    try:
        with pytest.raises(RuntimeError, match=SAP_WEBHOOK_SLUG):
            await ensure_remote_disconnect_webhook_route(cell)
    finally:
        await cell.http.aclose()
