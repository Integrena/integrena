"""Unit tests for flows_scenarios_commands using MockTransport and in-memory cell stubs."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from gridtwin.certification.client import (
    SAP_WEBHOOK_SECRET_REF,
    SAP_WEBHOOK_SLUG,
    CertificationConfig,
    LiveCellClient,
)
from gridtwin.certification.flows_scenarios_commands import (
    check_scen3_remote_disconnect_ingress_and_rules,
)
from gridtwin.certification.scenario_bootstrap import (
    REMOTE_DISCONNECT_EVENT_NAME,
    REMOTE_DISCONNECT_WORKFLOW_TYPE,
    ensure_remote_disconnect_webhook_route,
)

_FIXED_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


class _InMemoryCommandsCell(LiveCellClient):
    """Typed LiveCellClient double avoiding Postgres/Kafka sockets in command scenario tests."""

    def __init__(
        self,
        transport: httpx.MockTransport,
        *,
        strings_result: tuple[str, ...] = (),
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

    async def fetch_strings(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> tuple[str, ...]:
        _ = (sql, params)
        return self._strings_result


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
        return httpx.Response(404)

    cell = _InMemoryCommandsCell(httpx.MockTransport(_handle))
    try:
        assert await ensure_remote_disconnect_webhook_route(cell) == "ig_whk_sap"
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

    cell = _InMemoryCommandsCell(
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
