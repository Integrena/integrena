"""Idempotent bootstrappers and GridTwin control helpers for all-scenario live certification."""

from __future__ import annotations

import json
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import datetime

from gridtwin.certification.client import (
    SAP_WEBHOOK_SECRET_REF,
    SAP_WEBHOOK_SLUG,
    LiveCellClient,
    OperatorRole,
)
from gridtwin.certification.exhaustive_bootstrap import (
    ORACLE_MDM_SYSTEM,
    SAP_TARGET_SYSTEM,
)
from seedwork import utc_now

ORACLE_MDM_CONNECTION_SLUG = "gridtwin-oracle-mdm"
MAXIMO_CONNECTION_SLUG = "gridtwin-maximo-eam"
REMOTE_DISCONNECT_EVENT_NAME = "meter.remote_disconnect"
REMOTE_DISCONNECT_WORKFLOW_TYPE = "energy.RemoteDisconnectWorkflow"
ENTITY_INITIAL_PUSH_WORKFLOW_TYPE = "platform.EntityInitialPushWorkflow"

CIS_COMPONENT_ID = "cis_sap_isu"
EAM_COMPONENT_ID = "eam_maximo"
MDM_COMPONENT_ID = "mdm_oracle"
CIS_MOUNT_PATH = "/cis/sap-isu"
EAM_MOUNT_PATH = "/eam/maximo"

HEALTH_PROFILE_HEALTHY = "HEALTHY"
HEALTH_PROFILE_DEGRADED = "DEGRADED"
HEALTH_PROFILE_FAULTED = "FAULTED"
STAGES_SHAPE_3_STEP = "INBOUND_PROCESS_OUTBOUND"
OUTCOME_NO_NEW_DATA = "NO_NEW_DATA"


def gridtwin_admin_headers(cell: LiveCellClient) -> dict[str, str]:
    """Return optional Bearer admin header for GridTwin twin control endpoints."""
    token = cell.config.gridtwin_admin_token.strip()
    return {"Authorization": f"Bearer {token}"} if token else {}


async def set_gridtwin_health_profile(
    cell: LiveCellClient,
    *,
    component_id: str,
    health_profile: str,
) -> int:
    """Switch one GridTwin component's health profile (HEALTHY / DEGRADED / FAULTED)."""
    resp = await cell.http.patch(
        f"{cell.config.gridtwin_base_url}/twin/components/{component_id}",
        headers=gridtwin_admin_headers(cell),
        json={"health_profile": health_profile},
    )
    return resp.status_code


async def tick_gridtwin_component(
    cell: LiveCellClient,
    *,
    component_id: str,
) -> int:
    """Emit one deterministic living-utility mutation tick on a GridTwin component."""
    resp = await cell.http.post(
        f"{cell.config.gridtwin_base_url}/twin/components/{component_id}/tick",
        headers=gridtwin_admin_headers(cell),
    )
    return resp.status_code


async def tick_until_records_past_cursor(
    cell: LiveCellClient,
    *,
    component_id: str,
    mount_path: str,
    entity_name: str,
    cursor: str | None,
    max_ticks: int = 20,
) -> None:
    """Tick a GridTwin component until at least one new record exists past the live cursor."""
    params = {"cursor": cursor} if cursor else {}
    for _ in range(max_ticks):
        await tick_gridtwin_component(cell, component_id=component_id)
        resp = await cell.http.get(
            f"{cell.config.gridtwin_base_url}{mount_path}/discovery/entities/{entity_name}",
            params=params,
        )
        if resp.status_code == 200 and resp.json().get("records"):
            return


async def fetch_oracle_mdm_batch_count(cell: LiveCellClient) -> int:
    """Read live mdm_oracle batch receipt count from GridTwin /mdm/oracle/twin/stats."""
    resp = await cell.http.get(
        f"{cell.config.gridtwin_base_url}/mdm/oracle/twin/stats",
        headers=gridtwin_admin_headers(cell),
    )
    if resp.status_code != 200:
        return 0
    return int(resp.json().get("batches", 0))


async def ensure_oracle_mdm_connection(cell: LiveCellClient) -> tuple[str, str]:
    """Ensure an active Oracle MDM connection exists and passes live /test health check."""
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    conns = await cell.http.get(f"{api}/api/v1/connections", headers=admin_hdr)
    conns.raise_for_status()
    conn_id: str | None = None
    for item in conns.json().get("items", []):
        spec = item.get("connection", {})
        if (
            str(spec.get("category", "")).upper() == "MDM"
            and str(spec.get("vendor", "")).lower() == ORACLE_MDM_SYSTEM
            and str(spec.get("status", "")).upper() == "ACTIVE"
        ):
            conn_id = str(spec["id"])
            break

    if conn_id is None:
        create_resp = await cell.http.post(
            f"{api}/api/v1/connections",
            headers=admin_hdr,
            json={
                "slug": ORACLE_MDM_CONNECTION_SLUG,
                "name": "Oracle MDM",
                "category": "MDM",
                "vendor": ORACLE_MDM_SYSTEM,
                "protocol": "REST",
                "endpoint_url": f"{cell.config.gridtwin_base_url}/mdm/oracle",
                "auth_type": "NONE",
                "public_config_json": {"environment": "local", "role": "delivery_consumer"},
            },
        )
        create_resp.raise_for_status()
        conn_id = str(create_resp.json()["id"])

    test_resp = await cell.http.post(
        f"{api}/api/v1/connections/{conn_id}/test",
        headers=admin_hdr,
    )
    test_status = ""
    if test_resp.status_code == 200:
        test_status = str(test_resp.json().get("status", "")).upper()
    return (conn_id, test_status)


async def ensure_remote_disconnect_webhook_route(cell: LiveCellClient) -> str:
    """Ensure the SAP IS-U webhook endpoint routes meter.remote_disconnect to Temporal."""
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    resp = await cell.http.get(f"{api}/api/v1/webhook-endpoints", headers=admin_hdr)
    resp.raise_for_status()
    sap_ep = next(
        (ep for ep in resp.json().get("items", []) if ep.get("endpoint_slug") == SAP_WEBHOOK_SLUG),
        None,
    )
    if sap_ep is None:
        raise RuntimeError(f"Webhook endpoint '{SAP_WEBHOOK_SLUG}' not found in live cell.")
    ep_id = str(sap_ep["id"])
    for route in sap_ep.get("event_routes", []):
        if route.get("event_pattern") != REMOTE_DISCONNECT_EVENT_NAME:
            continue
        if route.get("is_active") and route.get("target_ref") == REMOTE_DISCONNECT_WORKFLOW_TYPE:
            return ep_id
        route_id = str(route.get("id") or "")
        if route_id:
            del_resp = await cell.http.delete(
                f"{api}/api/v1/webhook-endpoints/{ep_id}/routes/{route_id}",
                headers=admin_hdr,
            )
            del_resp.raise_for_status()

    create_resp = await cell.http.post(
        f"{api}/api/v1/webhook-endpoints/{ep_id}/routes",
        headers=admin_hdr,
        json={
            "event_pattern": REMOTE_DISCONNECT_EVENT_NAME,
            "payload_semantic": "COMMAND",
            "dispatch_mode": "START_WORKFLOW",
            "target_ref": REMOTE_DISCONNECT_WORKFLOW_TYPE,
            "priority": 10,
            "is_active": True,
        },
    )
    create_resp.raise_for_status()
    return ep_id


async def dispatch_signed_remote_disconnect_ingress(
    cell: LiveCellClient,
    *,
    batch_id: str,
    meter_serial: str,
    policy_key: str,
    clock: Callable[[], datetime] = utc_now,
) -> tuple[int, dict[str, object]]:
    """Send a real HMAC-signed SAP IS-U remote disconnect webhook to /api/v1/ingress."""
    await ensure_remote_disconnect_webhook_route(cell)
    secret = cell.read_secret(SAP_WEBHOOK_SECRET_REF)
    ts_int = int(clock().timestamp())
    body_obj: dict[str, object] = {
        "batch_id": batch_id,
        "source_system": SAP_TARGET_SYSTEM,
        "policy_key": policy_key,
        "commands": [
            {
                "meter_serial": meter_serial,
                "command_type": "DISCONNECT",
                "reason": "CERTIFICATION_SCENARIO_PROBE",
            }
        ],
    }
    raw = json.dumps(body_obj).encode("utf-8")
    sig = cell.sign_hmac(secret=secret, timestamp_unix=ts_int, body=raw)
    resp = await cell.http.post(
        f"{cell.config.api_base_url}/api/v1/ingress/{SAP_WEBHOOK_SLUG}",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": REMOTE_DISCONNECT_EVENT_NAME,
            "X-Integrena-Timestamp": str(ts_int),
            "X-Integrena-Signature": sig,
            "X-Idempotency-Key": batch_id,
        },
    )
    parsed: dict[str, object] = {}
    if resp.headers.get("content-type", "").startswith("application/json"):
        raw_json = resp.json()
        if isinstance(raw_json, dict):
            parsed = raw_json
    return (resp.status_code, parsed)


async def fetch_workflow_detail(
    cell: LiveCellClient,
    *,
    workflow_id: str,
    hdr: Mapping[str, str],
) -> dict[str, object] | None:
    """Fetch GET /api/v1/workflows/{workflow_id} and return parsed JSON object if HTTP 200."""
    enc_wf = "/".join(urllib.parse.quote(seg, safe="") for seg in workflow_id.split("/"))
    resp = await cell.http.get(
        f"{cell.config.api_base_url}/api/v1/workflows/{enc_wf}",
        headers=dict(hdr),
    )
    if resp.status_code != 200:
        return None
    body = resp.json()
    return body if isinstance(body, dict) else None


__all__ = [
    "CIS_COMPONENT_ID",
    "CIS_MOUNT_PATH",
    "EAM_COMPONENT_ID",
    "EAM_MOUNT_PATH",
    "ENTITY_INITIAL_PUSH_WORKFLOW_TYPE",
    "HEALTH_PROFILE_DEGRADED",
    "HEALTH_PROFILE_FAULTED",
    "HEALTH_PROFILE_HEALTHY",
    "MAXIMO_CONNECTION_SLUG",
    "MDM_COMPONENT_ID",
    "ORACLE_MDM_CONNECTION_SLUG",
    "OUTCOME_NO_NEW_DATA",
    "REMOTE_DISCONNECT_EVENT_NAME",
    "REMOTE_DISCONNECT_WORKFLOW_TYPE",
    "STAGES_SHAPE_3_STEP",
    "dispatch_signed_remote_disconnect_ingress",
    "ensure_oracle_mdm_connection",
    "ensure_remote_disconnect_webhook_route",
    "fetch_oracle_mdm_batch_count",
    "fetch_workflow_detail",
    "gridtwin_admin_headers",
    "set_gridtwin_health_profile",
    "tick_gridtwin_component",
    "tick_until_records_past_cursor",
]
