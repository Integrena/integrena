"""All-scenario live certification for Living Master-Data Sync & Outbound ERP Sync workflows."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from datetime import datetime, timedelta

from entity_sync import build_entity_initial_push_workflow_id
from gridtwin.certification.client import SAP_CONNECTION_SLUG, LiveCellClient, OperatorRole
from gridtwin.certification.exhaustive_bootstrap import (
    ensure_scheduled_entity,
    is_valid_workflow_outcome,
    trigger_and_wait_scheduled_sync,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    CIS_COMPONENT_ID,
    CIS_MOUNT_PATH,
    EAM_COMPONENT_ID,
    EAM_MOUNT_PATH,
    ENTITY_INITIAL_PUSH_WORKFLOW_TYPE,
    HEALTH_PROFILE_DEGRADED,
    HEALTH_PROFILE_FAULTED,
    HEALTH_PROFILE_HEALTHY,
    MAXIMO_CONNECTION_SLUG,
    OUTCOME_NO_NEW_DATA,
    fetch_workflow_detail,
    set_gridtwin_health_profile,
    tick_gridtwin_component,
    tick_until_records_past_cursor,
)
from seedwork import TRACE_ID_PREFIX, generate_id, utc_now
from temporal import TemporalConnectionConfig, WorkflowTaskQueue, connect_temporal_client


async def _find_connection_and_entity(
    cell: LiveCellClient,
    *,
    slug: str,
    entity_name: str,
    hdr: dict[str, str],
) -> tuple[str, str, str, str | None] | None:
    """Resolve (conn_id, entity_id, schedule_id, checkpoint_cursor) for a scheduled entity."""
    api = cell.config.api_base_url
    conns_resp = await cell.http.get(f"{api}/api/v1/connections", headers=hdr)
    conns_resp.raise_for_status()
    conns = conns_resp.json().get("items", [])
    entry = next((c for c in conns if c.get("connection", {}).get("slug") == slug), None)
    if entry is None:
        return None
    conn_id = str(entry["connection"]["id"])
    detail_resp = await cell.http.get(f"{api}/api/v1/connections/{conn_id}", headers=hdr)
    detail_resp.raise_for_status()
    detail = detail_resp.json()
    entities = detail.get("entities", [])
    target = next(
        (e for e in entities if e.get("is_enabled") and e.get("source_entity_name") == entity_name),
        None,
    )
    if target is None:
        return None
    schedule_id = await ensure_scheduled_entity(
        cell, conn_id=conn_id, entities=entities, target_ent=target, hdr=hdr
    )
    raw_cursor = target.get("checkpoint_cursor")
    cursor = str(raw_cursor) if isinstance(raw_cursor, str) and raw_cursor else None
    return (conn_id, str(target["id"]), schedule_id or "", cursor)


async def check_scen1_living_master_data_matrix(cell: LiveCellClient) -> SlaCheckResult:
    """Verify multi-entity scheduled delta, NO_NEW_DATA idempotency, DEGRADED dirty, and 503 recovery."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    hdr = await cell.auth_headers(OperatorRole.ADMIN)

    so_target = await _find_connection_and_entity(
        cell, slug=SAP_CONNECTION_SLUG, entity_name="ServiceOrders", hdr=hdr
    )
    prem_target = await _find_connection_and_entity(
        cell, slug=SAP_CONNECTION_SLUG, entity_name="Premises", hdr=hdr
    )
    wo_target = await _find_connection_and_entity(
        cell, slug=MAXIMO_CONNECTION_SLUG, entity_name="WorkOrders", hdr=hdr
    )
    if so_target is None or prem_target is None or wo_target is None:
        return SlaCheckResult(
            check_id="SCEN-01",
            name="Living Multi-Entity Sync Matrix (Delta, No-Data, Dirty, 503)",
            category=FlowCategory.ALL_SCENARIOS,
            passed=False,
            actual_ms=(time.perf_counter() - t0) * 1000.0,
            sla_ms=60_000.0,
            summary="Required scheduled entities (ServiceOrders/Premises/WorkOrders) missing.",
        )

    sap_conn_id, so_ent_id, so_sched, so_cursor = so_target
    _, prem_ent_id, prem_sched, prem_cursor = prem_target
    _, wo_ent_id, wo_sched, wo_cursor = wo_target

    # 1A. Happy-path multi-entity living utility ticks (CIS + EAM)
    for comp_id, mount_path, ent_name, cur in (
        (CIS_COMPONENT_ID, CIS_MOUNT_PATH, "ServiceOrders", so_cursor),
        (CIS_COMPONENT_ID, CIS_MOUNT_PATH, "Premises", prem_cursor),
        (EAM_COMPONENT_ID, EAM_MOUNT_PATH, "WorkOrders", wo_cursor),
    ):
        await tick_until_records_past_cursor(
            cell, component_id=comp_id, mount_path=mount_path, entity_name=ent_name, cursor=cur
        )
    so_run = await trigger_and_wait_scheduled_sync(
        cell, ent_id=so_ent_id, schedule_id=so_sched, hdr=hdr
    )
    prem_run = await trigger_and_wait_scheduled_sync(
        cell, ent_id=prem_ent_id, schedule_id=prem_sched, hdr=hdr
    )
    wo_run = await trigger_and_wait_scheduled_sync(
        cell, ent_id=wo_ent_id, schedule_id=wo_sched, hdr=hdr
    )
    delta_ok = (
        so_run[1] == "COMPLETED"
        and so_run[2] == "SCHEDULED"
        and so_run[3] >= 1
        and prem_run[1] == "COMPLETED"
        and prem_run[2] == "SCHEDULED"
        and prem_run[3] >= 1
        and wo_run[1] == "COMPLETED"
        and wo_run[2] == "SCHEDULED"
        and wo_run[3] >= 1
    )

    # 1B. Zero-change idempotency (NO_NEW_DATA)
    idle_run = await trigger_and_wait_scheduled_sync(
        cell, ent_id=so_ent_id, schedule_id=so_sched, hdr=hdr
    )
    idle_outcome = ""
    if idle_run[4]:
        idle_detail = await fetch_workflow_detail(cell, workflow_id=idle_run[4], hdr=hdr)
        if idle_detail is not None:
            ps = idle_detail.get("pipeline_summary")
            if isinstance(ps, dict):
                stages = ps.get("stages")
                if isinstance(stages, list) and stages and isinstance(stages[0], dict):
                    idle_outcome = str(stages[0].get("outcome", ""))
    no_data_ok = (
        idle_run[1] == "COMPLETED"
        and idle_run[2] == "SCHEDULED"
        and idle_run[3] == 0
        and idle_outcome == OUTCOME_NO_NEW_DATA
    )

    # 1C. Dirty/malformed injection under DEGRADED mode + guaranteed HEALTHY restore
    dirty_status = "SKIPPED"
    try:
        await set_gridtwin_health_profile(
            cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_DEGRADED
        )
        await tick_gridtwin_component(cell, component_id=CIS_COMPONENT_ID)
        dirty_run = await trigger_and_wait_scheduled_sync(
            cell, ent_id=so_ent_id, schedule_id=so_sched, hdr=hdr
        )
        dirty_status = dirty_run[1]
    finally:
        await set_gridtwin_health_profile(
            cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_HEALTHY
        )
    dirty_ok = dirty_status in {"COMPLETED", "PARTIAL"}

    # 1D. Downstream 503 outage isolation + recovery
    fault_test_http = 0
    fault_test_status = ""
    recover_test_status = ""
    try:
        await set_gridtwin_health_profile(
            cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_FAULTED
        )
        f_resp = await cell.http.post(f"{api}/api/v1/connections/{sap_conn_id}/test", headers=hdr)
        fault_test_http = f_resp.status_code
        if fault_test_http == 200:
            fault_test_status = str(f_resp.json().get("status", "")).upper()
    finally:
        await set_gridtwin_health_profile(
            cell, component_id=CIS_COMPONENT_ID, health_profile=HEALTH_PROFILE_HEALTHY
        )
    rec_resp = await cell.http.post(f"{api}/api/v1/connections/{sap_conn_id}/test", headers=hdr)
    if rec_resp.status_code == 200:
        recover_test_status = str(rec_resp.json().get("status", "")).upper()
    fault_recovery_ok = (
        fault_test_http == 200
        and fault_test_status != HEALTH_PROFILE_HEALTHY
        and recover_test_status == HEALTH_PROFILE_HEALTHY
    )

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = delta_ok and no_data_ok and dirty_ok and fault_recovery_ok and elapsed_ms <= 60_000.0
    return SlaCheckResult(
        check_id="SCEN-01",
        name="Living Multi-Entity Sync Matrix (Delta, No-Data, Dirty, 503)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=60_000.0,
        summary=(
            f"delta(SO={so_run[3]},PREM={prem_run[3]},WO={wo_run[3]}), "
            f"idle={idle_outcome}, degraded={dirty_status}, "
            f"fault={fault_test_status}->recover={recover_test_status}"
        ),
        metrics={
            "so_synced": so_run[3],
            "premises_synced": prem_run[3],
            "wo_synced": wo_run[3],
            "idle_outcome": idle_outcome,
            "degraded_status": dirty_status,
            "fault_status": fault_test_status,
            "recover_status": recover_test_status,
        },
    )


async def _ensure_service_order_sync_route(
    cell: LiveCellClient,
    *,
    source_conn_id: str,
    target_conn_id: str,
    hdr: dict[str, str],
) -> str | None:
    """Resolve or create an enabled SERVICE_ORDER EntitySyncRoute targeting target_conn_id."""
    api = cell.config.api_base_url
    list_resp = await cell.http.get(
        f"{api}/api/v1/entity-sync-routes",
        params={"entity_type": "SERVICE_ORDER", "enabled_only": "true"},
        headers=hdr,
    )
    list_resp.raise_for_status()
    for item in list_resp.json().get("items", []):
        if item.get("target_connection_id") == target_conn_id:
            return str(item["id"])
    create_resp = await cell.http.post(
        f"{api}/api/v1/entity-sync-routes",
        json={
            "name": "Cert ServiceOrder Route",
            "entity_type": "SERVICE_ORDER",
            "source_connection_id": source_conn_id,
            "target_connection_id": target_conn_id,
            "sync_direction": "ONE_WAY",
            "allowed_operations": ["CREATE", "UPDATE"],
            "reason": "SCEN-02 certification initial push route",
        },
        headers=hdr,
    )
    create_resp.raise_for_status()
    return str(create_resp.json()["id"])


def _build_initial_push_payload(
    *,
    route_id: str,
    target_conn_id: str,
    target_app_slug: str,
    origin_trace_id: str,
) -> dict[str, object]:
    """Build exact EntityInitialPushInput payload matching platform.EntityInitialPushWorkflow."""
    return {
        "entity_type": "SERVICE_ORDER",
        "route_id": route_id,
        "target_connection_id": target_conn_id,
        "target_app_slug": target_app_slug,
        "target_external_entity": "ServiceOrder",
        "origin_trace_id": origin_trace_id,
        "batch_size": 20,
    }


def _scen2_fail(t0: float, summary: str) -> SlaCheckResult:
    return SlaCheckResult(
        check_id="SCEN-02",
        name="Platform Entity Initial Push Matrix (Delivered -> Idempotent Skip)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=False,
        actual_ms=(time.perf_counter() - t0) * 1000.0,
        sla_ms=30_000.0,
        summary=summary,
    )


async def check_scen2_outbound_erp_sync_matrix(
    cell: LiveCellClient,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> SlaCheckResult:
    """Verify platform.EntityInitialPushWorkflow idempotent multi-app initial push."""
    t0 = time.perf_counter()
    _ = clock
    hdr = await cell.auth_headers(OperatorRole.ADMIN)
    conns_resp = await cell.http.get(f"{cell.config.api_base_url}/api/v1/connections", headers=hdr)
    conns_resp.raise_for_status()
    items = conns_resp.json().get("items", [])
    sap_entry = next(
        (c for c in items if c.get("connection", {}).get("slug") == SAP_CONNECTION_SLUG), None
    )
    if sap_entry is None:
        return _scen2_fail(t0, "SAP IS-U connection missing in live cell.")
    target_conn_id = str(sap_entry["connection"]["id"])
    target_app_slug = str(sap_entry["connection"].get("vendor") or "sap_isu")
    peer_entry = next(
        (c for c in items if str(c.get("connection", {}).get("id", "")) != target_conn_id), None
    )
    source_conn_id = str(peer_entry["connection"]["id"]) if peer_entry else target_conn_id
    route_id = await _ensure_service_order_sync_route(
        cell, source_conn_id=source_conn_id, target_conn_id=target_conn_id, hdr=hdr
    )
    if route_id is None:
        return _scen2_fail(t0, "Failed to resolve or create SERVICE_ORDER EntitySyncRoute.")
    tc = await connect_temporal_client(
        TemporalConnectionConfig(
            target_host=cell.config.temporal_address,
            namespace=cell.config.temporal_namespace,
        )
    )
    outcomes: list[object] = []
    for _pass_idx in range(2):
        trace_id = generate_id(TRACE_ID_PREFIX)
        wf_id = build_entity_initial_push_workflow_id(
            entity_type="SERVICE_ORDER", route_id=route_id, origin_trace_id=trace_id
        )
        res: object = await asyncio.wait_for(
            tc.execute_workflow(
                ENTITY_INITIAL_PUSH_WORKFLOW_TYPE,
                _build_initial_push_payload(
                    route_id=route_id,
                    target_conn_id=target_conn_id,
                    target_app_slug=target_app_slug,
                    origin_trace_id=trace_id,
                ),
                id=wf_id,
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                execution_timeout=timedelta(seconds=30),
            ),
            timeout=20.0,
        )
        outcomes.append(res)
    res1, res2 = outcomes
    p1_dispatched = int(res1.get("total_dispatched", 0)) if isinstance(res1, dict) else 0
    p1_failed = int(res1.get("total_failed", 0)) if isinstance(res1, dict) else 0
    p2_dispatched = int(res2.get("total_dispatched", 0)) if isinstance(res2, dict) else 0
    p2_failed = int(res2.get("total_failed", 0)) if isinstance(res2, dict) else 0
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        is_valid_workflow_outcome(res1)
        and is_valid_workflow_outcome(res2)
        and p1_failed == 0
        and p2_failed == 0
        and p2_dispatched == 0
        and elapsed_ms <= 30_000.0
    )
    return SlaCheckResult(
        check_id="SCEN-02",
        name="Platform Entity Initial Push Matrix (Delivered -> Idempotent Skip)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=(
            f"pass1(dispatched={p1_dispatched},failed={p1_failed}), "
            f"pass2(dispatched={p2_dispatched},failed={p2_failed})"
        ),
        metrics={
            "pass1_dispatched": p1_dispatched,
            "pass1_failed": p1_failed,
            "pass2_dispatched": p2_dispatched,
            "pass2_failed": p2_failed,
        },
    )


__all__ = [
    "check_scen1_living_master_data_matrix",
    "check_scen2_outbound_erp_sync_matrix",
]
