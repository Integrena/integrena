"""All-scenario live certification (SCEN-05) for Capability-Driven Connection Onboarding."""

from __future__ import annotations

import time
import uuid

from gridtwin.certification.client import (
    OUTAGE_STREAM_TOPIC,
    SAP_CONNECTION_SLUG,
    SAP_WEBHOOK_SLUG,
    LiveCellClient,
    OperatorRole,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    CIS_COMPONENT_ID,
    HEALTH_PROFILE_FAULTED,
    HEALTH_PROFILE_HEALTHY,
    MAXIMO_CONNECTION_SLUG,
    ORACLE_MDM_CONNECTION_SLUG,
    set_gridtwin_health_profile,
)

_DISCOVERY_SOURCE_LIVE = "LIVE_METADATA"
_DISCOVERY_SOURCE_CURATED = "CURATED_CATALOG"
_STRATEGY_CURATED = "curated_catalog"
_TAB_ENTITIES = "ENTITIES"
_TAB_WEBHOOKS = "WEBHOOKS"
_TAB_TOPICS = "TOPICS"
_TAB_PATHS = "PATHS"
_ERR_PATH_TRAVERSAL_BLOCKED = "PATH_TRAVERSAL_BLOCKED"


async def _find_connection_id(
    cell: LiveCellClient,
    *,
    hdr: dict[str, str],
    slug: str | None = None,
    vendors: tuple[str, ...] = (),
) -> str | None:
    resp = await cell.http.get(f"{cell.config.api_base_url}/api/v1/connections", headers=hdr)
    resp.raise_for_status()
    items = resp.json().get("items", [])
    for entry in items:
        conn = entry.get("connection", {})
        if slug is not None and conn.get("slug") == slug:
            return str(conn["id"])
        if vendors and str(conn.get("vendor", "")).lower() in vendors:
            return str(conn["id"])
    return None


async def _create_ephemeral_connection(
    cell: LiveCellClient,
    *,
    hdr: dict[str, str],
    payload: dict[str, object],
) -> str | None:
    resp = await cell.http.post(
        f"{cell.config.api_base_url}/api/v1/connections",
        headers=hdr,
        json=payload,
    )
    if resp.status_code != 201:
        return None
    return str(resp.json()["id"])


async def _delete_connection_quietly(
    cell: LiveCellClient,
    *,
    hdr: dict[str, str],
    conn_id: str | None,
) -> None:
    if not conn_id:
        return
    await cell.http.delete(
        f"{cell.config.api_base_url}/api/v1/connections/{conn_id}",
        headers=hdr,
    )


async def check_scen5_capability_driven_onboarding(cell: LiveCellClient) -> SlaCheckResult:
    """Certify all 4 onboarding categories, RBAC guardrails, CWE-22 block, and fault isolation."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    viewer_hdr = await cell.auth_headers(OperatorRole.VIEWER)

    sap_id = await _find_connection_id(cell, hdr=admin_hdr, slug=SAP_CONNECTION_SLUG)
    maximo_id = await _find_connection_id(cell, hdr=admin_hdr, slug=MAXIMO_CONNECTION_SLUG)
    mdm_id = await _find_connection_id(
        cell, hdr=admin_hdr, slug=ORACLE_MDM_CONNECTION_SLUG, vendors=("oracle_mdm",)
    )
    if sap_id is None or maximo_id is None or mdm_id is None:
        return SlaCheckResult(
            check_id="SCEN-05",
            name="Capability-Driven Onboarding Matrix (Live, Curated, Webhook, Topics, Paths)",
            category=FlowCategory.ALL_SCENARIOS,
            passed=False,
            actual_ms=(time.perf_counter() - t0) * 1000.0,
            sla_ms=30_000.0,
            summary="Required cell connections (SAP IS-U / Maximo EAM / Oracle MDM) missing.",
        )

    # 5A: LIVE_METADATA discovery on SAP IS-U & Maximo EAM
    sap_detail = await cell.http.get(f"{api}/api/v1/connections/{sap_id}", headers=admin_hdr)
    sap_detail.raise_for_status()
    sap_tabs = sap_detail.json().get("capabilities", {}).get("inspection_tabs", [])

    sap_disc = await cell.http.post(
        f"{api}/api/v1/connections/{sap_id}/discover", headers=admin_hdr
    )
    max_disc = await cell.http.post(
        f"{api}/api/v1/connections/{maximo_id}/discover", headers=admin_hdr
    )
    live_ok = (
        sap_tabs == [_TAB_ENTITIES, _TAB_WEBHOOKS]
        and sap_disc.status_code == 200
        and sap_disc.json().get("discovery_source") == _DISCOVERY_SOURCE_LIVE
        and len(sap_disc.json().get("items", [])) > 0
        and max_disc.status_code == 200
        and max_disc.json().get("discovery_source") == _DISCOVERY_SOURCE_LIVE
    )

    # 5B: CURATED_CATALOG instant discovery on Oracle MDM (zero wasted 404 probe)
    mdm_detail = await cell.http.get(f"{api}/api/v1/connections/{mdm_id}", headers=admin_hdr)
    mdm_detail.raise_for_status()
    mdm_strategy = mdm_detail.json().get("capabilities", {}).get("discovery_strategy")
    mdm_disc = await cell.http.post(
        f"{api}/api/v1/connections/{mdm_id}/discover", headers=admin_hdr
    )
    curated_ok = (
        mdm_strategy == _STRATEGY_CURATED
        and mdm_disc.status_code == 200
        and mdm_disc.json().get("discovery_source") == _DISCOVERY_SOURCE_CURATED
        and len(mdm_disc.json().get("items", [])) > 0
    )

    # 5C: Push Webhook Recent Samples + VIEWER 403 RBAC
    wh_list = await cell.http.get(f"{api}/api/v1/webhook-endpoints", headers=admin_hdr)
    wh_list.raise_for_status()
    sap_wh = next(
        (
            ep
            for ep in wh_list.json().get("items", [])
            if ep.get("endpoint_slug") == SAP_WEBHOOK_SLUG
        ),
        None,
    )
    webhook_ok = False
    viewer_webhook_403 = False
    if sap_wh is not None:
        wh_id = str(sap_wh["id"])
        viewer_wh = await cell.http.get(
            f"{api}/api/v1/webhook-endpoints/{wh_id}/recent-samples", headers=viewer_hdr
        )
        viewer_webhook_403 = viewer_wh.status_code == 403
        op_wh = await cell.http.get(
            f"{api}/api/v1/webhook-endpoints/{wh_id}/recent-samples", headers=admin_hdr
        )
        webhook_ok = op_wh.status_code == 200 and isinstance(op_wh.json().get("items"), list)

    suffix = uuid.uuid4().hex[:8]
    kafka_id: str | None = None
    sftp_id: str | None = None
    topics_ok = False
    paths_ok = False
    traversal_blocked = False
    viewer_topics_403 = False
    fault_isolated = False

    try:
        # 5D: Live Redpanda Kafka Topic Inspection + Peek
        kafka_id = await _create_ephemeral_connection(
            cell,
            hdr=admin_hdr,
            payload={
                "slug": f"cert-kafka-{suffix}",
                "name": f"Cert Kafka {suffix}",
                "category": "MESSAGING",
                "vendor": "kafka",
                "protocol": "KAFKA",
                "endpoint_url": cell.config.kafka_bootstrap_servers,
                "auth_type": "NONE",
            },
        )
        if kafka_id is not None:
            k_detail = await cell.http.get(
                f"{api}/api/v1/connections/{kafka_id}", headers=admin_hdr
            )
            k_tabs = k_detail.json().get("capabilities", {}).get("inspection_tabs", [])
            v_topics = await cell.http.post(
                f"{api}/api/v1/connections/{kafka_id}/inspect/topics",
                headers=viewer_hdr,
                json={"peek_limit": 0},
            )
            viewer_topics_403 = v_topics.status_code == 403
            t_resp = await cell.http.post(
                f"{api}/api/v1/connections/{kafka_id}/inspect/topics",
                headers=admin_hdr,
                json={"peek_topic": OUTAGE_STREAM_TOPIC, "peek_limit": 2},
            )
            topic_names = (
                {str(t.get("topic")) for t in t_resp.json().get("topics", [])}
                if t_resp.status_code == 200
                else set()
            )
            topics_ok = (
                k_tabs == [_TAB_TOPICS]
                and t_resp.status_code == 200
                and OUTAGE_STREAM_TOPIC in topic_names
            )

        # 5E: Live Object-Storage / SFTP Drop Path Inspection + CWE-22 Block
        sftp_id = await _create_ephemeral_connection(
            cell,
            hdr=admin_hdr,
            payload={
                "slug": f"cert-sftp-{suffix}",
                "name": f"Cert SFTP {suffix}",
                "category": "GATEWAY",
                "vendor": "sftp",
                "protocol": "SFTP",
                "endpoint_url": "sftp://127.0.0.1:2222/bronze",
                "auth_type": "NONE",
            },
        )
        if sftp_id is not None:
            s_detail = await cell.http.get(f"{api}/api/v1/connections/{sftp_id}", headers=admin_hdr)
            s_tabs = s_detail.json().get("capabilities", {}).get("inspection_tabs", [])
            p_resp = await cell.http.post(
                f"{api}/api/v1/connections/{sftp_id}/inspect/paths",
                headers=admin_hdr,
                json={"directory": "", "glob_pattern": "*"},
            )
            bad_p = await cell.http.post(
                f"{api}/api/v1/connections/{sftp_id}/inspect/paths",
                headers=admin_hdr,
                json={"directory": "../etc/passwd", "glob_pattern": "*"},
            )
            paths_ok = s_tabs == [_TAB_PATHS] and p_resp.status_code == 200
            traversal_blocked = (
                bad_p.status_code == 422
                and bad_p.json().get("detail", {}).get("code") == _ERR_PATH_TRAVERSAL_BLOCKED
            )

        # 5F: Live Outage Isolation (SAP IS-U FAULTED must return 502/503, never catalog!)
        await set_gridtwin_health_profile(
            cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_FAULTED
        )
        fault_disc = await cell.http.post(
            f"{api}/api/v1/connections/{sap_id}/discover", headers=admin_hdr
        )
        fault_isolated = fault_disc.status_code in (502, 503)
    finally:
        await set_gridtwin_health_profile(
            cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_HEALTHY
        )
        await _delete_connection_quietly(cell, hdr=admin_hdr, conn_id=kafka_id)
        await _delete_connection_quietly(cell, hdr=admin_hdr, conn_id=sftp_id)

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = all(
        (
            live_ok,
            curated_ok,
            webhook_ok,
            viewer_webhook_403,
            topics_ok,
            viewer_topics_403,
            paths_ok,
            traversal_blocked,
            fault_isolated,
        )
    )
    summary = (
        f"5A_live={live_ok} 5B_curated={curated_ok} 5C_webhook={webhook_ok}(403={viewer_webhook_403}) "
        f"5D_topics={topics_ok}(403={viewer_topics_403}) 5E_paths={paths_ok}(cwe22={traversal_blocked}) "
        f"5F_fault503={fault_isolated}"
    )
    return SlaCheckResult(
        check_id="SCEN-05",
        name="Capability-Driven Onboarding Matrix (Live, Curated, Webhook, Topics, Paths)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=summary,
        metrics={
            "live_ok": int(live_ok),
            "curated_ok": int(curated_ok),
            "webhook_ok": int(webhook_ok),
            "topics_ok": int(topics_ok),
            "paths_ok": int(paths_ok),
            "traversal_blocked": int(traversal_blocked),
            "fault_isolated": int(fault_isolated),
        },
    )


__all__ = ["check_scen5_capability_driven_onboarding"]
