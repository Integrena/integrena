"""Unit tests for all-scenario certification flows using MockTransport and in-memory cell stubs."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from gridtwin.certification.cli import run_check_safe
from gridtwin.certification.client import (
    SAP_CONNECTION_SLUG,
    SAP_WEBHOOK_SECRET_REF,
    SAP_WEBHOOK_SLUG,
    CertificationConfig,
    LiveCellClient,
)
from gridtwin.certification.flows_scenarios_commands import (
    check_scen3_remote_disconnect_ingress_and_rules,
)
from gridtwin.certification.flows_scenarios_sync import (
    _find_connection_and_entity,
    check_scen1_living_master_data_matrix,
    check_scen2_outbound_erp_sync_matrix,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    REMOTE_DISCONNECT_EVENT_NAME,
    REMOTE_DISCONNECT_WORKFLOW_TYPE,
    ensure_remote_disconnect_webhook_route,
)

_FIXED_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


class _InMemoryLiveCell(LiveCellClient):
    """Typed LiveCellClient test double avoiding Postgres/Kafka sockets in pure unit tests."""

    def __init__(
        self,
        transport: httpx.MockTransport,
        *,
        strings_result: tuple[str, ...] = (),
        first_row_result: dict[str, object] | None = None,
        first_row_sequence: list[dict[str, object] | None] | None = None,
        secrets_dir: Path | None = None,
    ) -> None:
        super().__init__(
            CertificationConfig(
                api_base_url="http://api.test",
                gridtwin_base_url="http://gridtwin.test",
                keycloak_token_url="http://kc.test/token",
                secrets_dirs=(secrets_dir,) if secrets_dir is not None else (),
            ),
            http_client=httpx.AsyncClient(transport=transport),
        )
        self._strings_result = strings_result
        self._first_row_result = first_row_result
        self._first_row_seq = list(first_row_sequence) if first_row_sequence is not None else []
        self._first_row_idx = 0

    async def fetch_strings(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> tuple[str, ...]:
        _ = (sql, params)
        return self._strings_result

    async def fetch_first_row(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> dict[str, object] | None:
        _ = (sql, params)
        if self._first_row_seq:
            idx = min(self._first_row_idx, len(self._first_row_seq) - 1)
            self._first_row_idx += 1
            return self._first_row_seq[idx]
        return self._first_row_result


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_check_safe_returns_underlying_result_on_success() -> None:
    expected = SlaCheckResult(
        check_id="SCEN-00",
        name="Success Probe",
        category=FlowCategory.ALL_SCENARIOS,
        passed=True,
        actual_ms=12.5,
        sla_ms=100.0,
        summary="ok",
    )

    async def _ok() -> SlaCheckResult:
        return expected

    actual = await run_check_safe(
        check_id="SCEN-00",
        name="Success Probe",
        category=FlowCategory.ALL_SCENARIOS,
        sla_ms=100.0,
        runner=_ok,
    )
    assert actual == expected


@pytest.mark.unit
@pytest.mark.asyncio
async def test_find_connection_entity_resolves_scheduled_cursor() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/api/v1/connections":
            return httpx.Response(
                200,
                json={"items": [{"connection": {"id": "ig_con_sap", "slug": SAP_CONNECTION_SLUG}}]},
            )
        if req.method == "GET" and req.url.path == "/api/v1/connections/ig_con_sap":
            return httpx.Response(
                200,
                json={
                    "entities": [
                        {
                            "id": "ig_ent_so",
                            "source_entity_name": "ServiceOrders",
                            "canonical_entity_type": "SERVICE_ORDER",
                            "is_enabled": True,
                            "sync_mode": "SCHEDULED",
                            "temporal_schedule_id": "sync-sched-so",
                            "checkpoint_cursor": "eyJvIjoxMDB9",
                        }
                    ]
                },
            )
        return httpx.Response(404)

    cell = _InMemoryLiveCell(httpx.MockTransport(_handle))
    try:
        found = await _find_connection_and_entity(
            cell, slug=SAP_CONNECTION_SLUG, entity_name="ServiceOrders", hdr={}
        )
        assert found == ("ig_con_sap", "ig_ent_so", "sync-sched-so", "eyJvIjoxMDB9")

        missing_ent = await _find_connection_and_entity(
            cell, slug=SAP_CONNECTION_SLUG, entity_name="UnknownEntity", hdr={}
        )
        assert missing_ent is None

        missing_conn = await _find_connection_and_entity(
            cell, slug="missing-slug", entity_name="ServiceOrders", hdr={}
        )
        assert missing_conn is None
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen1_reports_clean_failure_when_required_entities_absent() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok"})
        if req.method == "GET" and req.url.path == "/api/v1/connections":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    cell = _InMemoryLiveCell(httpx.MockTransport(_handle))
    try:
        res = await check_scen1_living_master_data_matrix(cell)
        assert res.check_id == "SCEN-01"
        assert res.passed is False
        assert "missing" in res.summary.lower()
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen2_reports_clean_failure_when_no_service_orders_exist() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok"})
        return httpx.Response(404)

    cell = _InMemoryLiveCell(httpx.MockTransport(_handle))
    try:
        res = await check_scen2_outbound_erp_sync_matrix(cell, clock=lambda: _FIXED_NOW)
        assert res.check_id == "SCEN-02"
        assert res.passed is False
        assert "No ServiceOrder" in res.summary
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ensure_remote_disconnect_route_reuses_existing_active_route() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok"})
        if req.method == "GET" and req.url.path == "/api/v1/webhook-endpoints":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "ig_whk_sap",
                            "endpoint_slug": "gridtwin-sap-isu-realtime",
                            "event_routes": [
                                {
                                    "is_active": True,
                                    "event_pattern": REMOTE_DISCONNECT_EVENT_NAME,
                                    "target_ref": REMOTE_DISCONNECT_WORKFLOW_TYPE,
                                }
                            ],
                        }
                    ]
                },
            )
        return httpx.Response(404)

    cell = _InMemoryLiveCell(httpx.MockTransport(_handle))
    try:
        ep_id = await ensure_remote_disconnect_webhook_route(cell)
        assert ep_id == "ig_whk_sap"
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen1_executes_full_living_utility_matrix_via_mock_transport() -> None:
    health_state = "HEALTHY"

    def _handle(req: httpx.Request) -> httpx.Response:
        nonlocal health_state
        p = req.url.path
        if p == "/token":
            return httpx.Response(200, json={"access_token": "tok"})
        if req.method == "GET" and p == "/api/v1/connections":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"connection": {"id": "ig_con_sap", "slug": SAP_CONNECTION_SLUG}},
                        {"connection": {"id": "ig_con_eam", "slug": "gridtwin-maximo-eam"}},
                    ]
                },
            )
        if req.method == "GET" and p == "/api/v1/connections/ig_con_sap":
            return httpx.Response(
                200,
                json={
                    "entities": [
                        {
                            "id": "ig_ent_so",
                            "source_entity_name": "ServiceOrders",
                            "canonical_entity_type": "SERVICE_ORDER",
                            "is_enabled": True,
                            "sync_mode": "SCHEDULED",
                            "temporal_schedule_id": "sched-so",
                            "checkpoint_cursor": "eyJvIjoxMDB9",
                        },
                        {
                            "id": "ig_ent_prem",
                            "source_entity_name": "Premises",
                            "canonical_entity_type": "PREMISE",
                            "is_enabled": True,
                            "sync_mode": "SCHEDULED",
                            "temporal_schedule_id": "sched-prem",
                            "checkpoint_cursor": "eyJvIjoyMDB9",
                        },
                    ]
                },
            )
        if req.method == "GET" and p == "/api/v1/connections/ig_con_eam":
            return httpx.Response(
                200,
                json={
                    "entities": [
                        {
                            "id": "ig_ent_wo",
                            "source_entity_name": "WorkOrders",
                            "canonical_entity_type": "WORK_ORDER",
                            "is_enabled": True,
                            "sync_mode": "SCHEDULED",
                            "temporal_schedule_id": "sched-wo",
                            "checkpoint_cursor": "eyJvIjo1MH0=",
                        }
                    ]
                },
            )
        if req.method == "POST" and p.endswith("/tick"):
            return httpx.Response(200, json={"emitted_count": 5})
        if req.method == "GET" and "/discovery/entities/" in p:
            return httpx.Response(200, json={"records": [{"id": "rec-1"}]})
        if req.method == "POST" and p.endswith("/trigger"):
            return httpx.Response(202, json={"triggered": True})
        if req.method == "GET" and p == "/api/v1/workflows/wf-idle":
            return httpx.Response(
                200, json={"pipeline_summary": {"stages": [{"outcome": "NO_NEW_DATA"}]}}
            )
        if req.method == "PATCH" and p == "/twin/components/cis_sap_isu":
            health_state = str(req.read().decode("utf-8"))
            return httpx.Response(200, json={"ok": True})
        if req.method == "POST" and p == "/api/v1/connections/ig_con_sap/test":
            st = "UNREACHABLE" if "FAULTED" in health_state else "HEALTHY"
            return httpx.Response(200, json={"status": st})
        return httpx.Response(404)

    rows: list[dict[str, object] | None] = [
        {
            "status": "COMPLETED",
            "trigger_type": "SCHEDULED",
            "records_synced": 5,
            "temporal_workflow_id": "wf-so",
        },
        {
            "status": "COMPLETED",
            "trigger_type": "SCHEDULED",
            "records_synced": 5,
            "temporal_workflow_id": "wf-prem",
        },
        {
            "status": "COMPLETED",
            "trigger_type": "SCHEDULED",
            "records_synced": 5,
            "temporal_workflow_id": "wf-wo",
        },
        {
            "status": "COMPLETED",
            "trigger_type": "SCHEDULED",
            "records_synced": 0,
            "temporal_workflow_id": "wf-idle",
        },
        {
            "status": "PARTIAL",
            "trigger_type": "SCHEDULED",
            "records_synced": 5,
            "temporal_workflow_id": "wf-dirty",
        },
    ]
    cell = _InMemoryLiveCell(httpx.MockTransport(_handle), first_row_sequence=rows)
    try:
        res = await check_scen1_living_master_data_matrix(cell)
        assert res.passed is True
        assert res.metrics["idle_outcome"] == "NO_NEW_DATA"
        assert res.metrics["degraded_status"] == "PARTIAL"
        assert res.metrics["recover_status"] == "HEALTHY"
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen3_reports_failure_when_signed_ingress_rejected(tmp_path: Path) -> None:
    (tmp_path / SAP_WEBHOOK_SECRET_REF).write_text("unit-secret", encoding="utf-8")

    def _handle(req: httpx.Request) -> httpx.Response:
        p = req.url.path
        if p == "/token":
            return httpx.Response(200, json={"access_token": "tok"})
        if req.method == "GET" and p == "/api/v1/connections":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "connection": {
                                "id": "ig_con_zonos",
                                "category": "HES",
                                "vendor": "zonos",
                                "status": "ACTIVE",
                            }
                        }
                    ]
                },
            )
        if req.method == "GET" and p == "/api/v1/policies":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "is_active": True,
                            "policy_type": "energy.remote_disconnect",
                            "policy_key": "credit_disconnect_default",
                        }
                    ]
                },
            )
        if req.method == "GET" and p == "/api/v1/webhook-endpoints":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "ig_whk_sap",
                            "endpoint_slug": SAP_WEBHOOK_SLUG,
                            "event_routes": [
                                {
                                    "is_active": True,
                                    "event_pattern": REMOTE_DISCONNECT_EVENT_NAME,
                                    "target_ref": REMOTE_DISCONNECT_WORKFLOW_TYPE,
                                }
                            ],
                        }
                    ]
                },
            )
        if req.method == "POST" and p == f"/api/v1/ingress/{SAP_WEBHOOK_SLUG}":
            return httpx.Response(422, json={"detail": "bad payload"})
        return httpx.Response(404)

    cell = _InMemoryLiveCell(
        httpx.MockTransport(_handle),
        strings_result=("ZON-4200001",),
        secrets_dir=tmp_path,
    )
    try:
        res = await check_scen3_remote_disconnect_ingress_and_rules(cell, clock=lambda: _FIXED_NOW)
        assert res.check_id == "SCEN-03"
        assert res.passed is False
        assert res.metrics["ingress_http"] == 422
    finally:
        await cell.http.aclose()
