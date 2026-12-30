"""Unit tests for SCEN-05 Capability-Driven Connection Onboarding certification check."""

from __future__ import annotations

import json

import httpx
import pytest

from gridtwin.certification.client import (
    OUTAGE_STREAM_TOPIC,
    SAP_CONNECTION_SLUG,
    SAP_WEBHOOK_SLUG,
    CertificationConfig,
    LiveCellClient,
)
from gridtwin.certification.flows_scenarios_onboarding import (
    check_scen5_capability_driven_onboarding,
)
from gridtwin.certification.scenario_bootstrap import (
    CIS_COMPONENT_ID,
    HEALTH_PROFILE_FAULTED,
    HEALTH_PROFILE_HEALTHY,
    MAXIMO_CONNECTION_SLUG,
    ORACLE_MDM_CONNECTION_SLUG,
)


def _make_cell(transport: httpx.MockTransport) -> LiveCellClient:
    return LiveCellClient(
        CertificationConfig(
            api_base_url="http://api.test",
            gridtwin_base_url="http://gridtwin.test",
            keycloak_token_url="http://kc.test/token",
        ),
        http_client=httpx.AsyncClient(transport=transport),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen5_passes_across_all_onboarding_categories() -> None:
    health_transitions: list[str] = []
    deleted_ids: list[str] = []
    sap_faulted = False

    def _handle(req: httpx.Request) -> httpx.Response:
        nonlocal sap_faulted
        p = req.url.path
        auth = req.headers.get("Authorization", "")
        is_viewer = "viewer" in auth
        if p == "/token":
            body = req.content.decode("utf-8")
            tok = "tok-viewer" if "viewer" in body else "tok-admin"
            return httpx.Response(200, json={"access_token": tok})
        if req.method == "GET" and p == "/api/v1/connections":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "connection": {
                                "id": "con_sap",
                                "slug": SAP_CONNECTION_SLUG,
                                "vendor": "sap_isu",
                            }
                        },
                        {
                            "connection": {
                                "id": "con_max",
                                "slug": MAXIMO_CONNECTION_SLUG,
                                "vendor": "ibm_maximo",
                            }
                        },
                        {
                            "connection": {
                                "id": "con_mdm",
                                "slug": ORACLE_MDM_CONNECTION_SLUG,
                                "vendor": "oracle_mdm",
                            }
                        },
                    ]
                },
            )
        if req.method == "POST" and p == "/api/v1/connections":
            payload = json.loads(req.content.decode("utf-8"))
            cid = "con_kafka_tmp" if payload["protocol"] == "KAFKA" else "con_sftp_tmp"
            return httpx.Response(201, json={"id": cid})
        if req.method == "DELETE" and p.startswith("/api/v1/connections/"):
            deleted_ids.append(p.rsplit("/", 1)[-1])
            return httpx.Response(204)
        if req.method == "GET" and p == "/api/v1/connections/con_sap":
            return httpx.Response(
                200, json={"capabilities": {"inspection_tabs": ["ENTITIES", "WEBHOOKS"]}}
            )
        if req.method == "GET" and p == "/api/v1/connections/con_mdm":
            return httpx.Response(
                200, json={"capabilities": {"discovery_strategy": "curated_catalog"}}
            )
        if req.method == "GET" and p == "/api/v1/connections/con_kafka_tmp":
            return httpx.Response(200, json={"capabilities": {"inspection_tabs": ["TOPICS"]}})
        if req.method == "GET" and p == "/api/v1/connections/con_sftp_tmp":
            return httpx.Response(200, json={"capabilities": {"inspection_tabs": ["PATHS"]}})
        if req.method == "POST" and p == "/api/v1/connections/con_sap/discover":
            if sap_faulted:
                return httpx.Response(502, json={"detail": {"code": "UPSTREAM_503"}})
            return httpx.Response(
                200,
                json={"discovery_source": "LIVE_METADATA", "items": [{"name": "ServiceOrders"}]},
            )
        if req.method == "POST" and p == "/api/v1/connections/con_max/discover":
            return httpx.Response(
                200, json={"discovery_source": "LIVE_METADATA", "items": [{"name": "WorkOrders"}]}
            )
        if req.method == "POST" and p == "/api/v1/connections/con_mdm/discover":
            return httpx.Response(
                200,
                json={
                    "discovery_source": "CURATED_CATALOG",
                    "items": [{"name": "IntervalReadings"}],
                },
            )
        if req.method == "GET" and p == "/api/v1/webhook-endpoints":
            return httpx.Response(
                200, json={"items": [{"id": "wh_sap", "endpoint_slug": SAP_WEBHOOK_SLUG}]}
            )
        if req.method == "GET" and p == "/api/v1/webhook-endpoints/wh_sap/recent-samples":
            if is_viewer:
                return httpx.Response(403)
            return httpx.Response(200, json={"endpoint_id": "wh_sap", "items": []})
        if req.method == "POST" and p == "/api/v1/connections/con_kafka_tmp/inspect/topics":
            if is_viewer:
                return httpx.Response(403)
            return httpx.Response(
                200,
                json={
                    "connection_id": "con_kafka_tmp",
                    "topics": [{"topic": OUTAGE_STREAM_TOPIC, "partition_count": 3}],
                    "samples": [],
                },
            )
        if req.method == "POST" and p == "/api/v1/connections/con_sftp_tmp/inspect/paths":
            body = json.loads(req.content.decode("utf-8"))
            if ".." in body.get("directory", ""):
                return httpx.Response(422, json={"detail": {"code": "PATH_TRAVERSAL_BLOCKED"}})
            return httpx.Response(
                200,
                json={
                    "connection_id": "con_sftp_tmp",
                    "directory": "/",
                    "glob_pattern": "*",
                    "matched_count": 0,
                    "entries": [],
                },
            )
        if req.method == "PATCH" and p == f"/twin/components/{CIS_COMPONENT_ID}":
            prof = json.loads(req.content.decode("utf-8"))["health_profile"]
            health_transitions.append(prof)
            sap_faulted = prof == HEALTH_PROFILE_FAULTED
            return httpx.Response(200, json={"health_profile": prof})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle))
    try:
        res = await check_scen5_capability_driven_onboarding(cell)
        assert res.check_id == "SCEN-05"
        assert res.passed is True
        assert health_transitions == [HEALTH_PROFILE_FAULTED, HEALTH_PROFILE_HEALTHY]
        assert set(deleted_ids) == {"con_kafka_tmp", "con_sftp_tmp"}
    finally:
        await cell.http.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_scen5_fails_gracefully_when_required_connections_missing() -> None:
    def _handle(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/token":
            return httpx.Response(200, json={"access_token": "tok"})
        if req.method == "GET" and req.url.path == "/api/v1/connections":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    cell = _make_cell(httpx.MockTransport(_handle))
    try:
        res = await check_scen5_capability_driven_onboarding(cell)
        assert res.check_id == "SCEN-05"
        assert res.passed is False
        assert "missing" in res.summary.lower()
    finally:
        await cell.http.aclose()
