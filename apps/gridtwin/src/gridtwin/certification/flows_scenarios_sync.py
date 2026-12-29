"""All-scenario live certification for Living Master-Data Sync & Outbound ERP Sync workflows."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from datetime import datetime, timedelta

from gridtwin.certification.client import SAP_CONNECTION_SLUG, LiveCellClient, OperatorRole
from gridtwin.certification.exhaustive_bootstrap import (
    SAP_TARGET_SYSTEM,
    ensure_scheduled_entity,
    is_valid_workflow_outcome,
    select_sync_target,
    trigger_and_wait_scheduled_sync,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    CIS_COMPONENT_ID,
    CIS_MOUNT_PATH,
    EAM_COMPONENT_ID,
    EAM_MOUNT_PATH,
    HEALTH_PROFILE_DEGRADED,
    HEALTH_PROFILE_FAULTED,
    HEALTH_PROFILE_HEALTHY,
    MAXIMO_CONNECTION_SLUG,
    OUTCOME_NO_NEW_DATA,
    SERVICE_ORDER_SYNC_WORKFLOW_TYPE,
    STAGES_SHAPE_3_STEP,
    fetch_workflow_detail,
    set_gridtwin_health_profile,
    tick_gridtwin_component,
    tick_until_records_past_cursor,
)
from seedwork import utc_now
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


async def check_scen2_outbound_erp_sync_matrix(
    cell: LiveCellClient,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> SlaCheckResult:
    """Verify Outbound ERP ServiceOrderSyncWorkflow Pass-1 delivery and Pass-2 UNCHANGED_SKIPPED."""
    t0 = time.perf_counter()
    ts = int(clock().timestamp())
    hdr = await cell.auth_headers(OperatorRole.ADMIN)

    unmapped = await cell.fetch_strings(
        "SELECT so.id FROM service_orders so "
        "LEFT JOIN global_entity_map g ON g.canonical_id = so.id "
        "AND g.external_system = :sys AND g.entity_type = 'SERVICE_ORDER' "
        "WHERE g.id IS NULL ORDER BY so.updated_at_utc DESC LIMIT 1",
        {"sys": SAP_TARGET_SYSTEM},
    )
    so_id = (
        unmapped[0]
        if unmapped
        else await select_sync_target(
            cell,
            entity_type="SERVICE_ORDER",
            fallback_sql="SELECT id FROM service_orders LIMIT 1",
            fallback_value=None,
        )
    )
    if so_id is None:
        return SlaCheckResult(
            check_id="SCEN-02",
            name="Outbound ERP Sync Matrix (Delivered -> Up-To-Date Skip)",
            category=FlowCategory.ALL_SCENARIOS,
            passed=False,
            actual_ms=(time.perf_counter() - t0) * 1000.0,
            sla_ms=30_000.0,
            summary="No ServiceOrder available in canonical store.",
        )

    tc = await connect_temporal_client(
        TemporalConnectionConfig(
            target_host=cell.config.temporal_address,
            namespace=cell.config.temporal_namespace,
        )
    )
    wf1_id = f"cert-scen-sos-p1-{ts}"
    wf2_id = f"cert-scen-sos-p2-{ts}"
    res1: object = await asyncio.wait_for(
        tc.execute_workflow(
            SERVICE_ORDER_SYNC_WORKFLOW_TYPE,
            {
                "service_order_id": so_id,
                "target_system": SAP_TARGET_SYSTEM,
                "idempotency_key": wf1_id,
                "correlation_id": wf1_id,
                "parent_wait_timeout_seconds": 5,
            },
            id=wf1_id,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            execution_timeout=timedelta(seconds=30),
        ),
        timeout=20.0,
    )
    res2: object = await asyncio.wait_for(
        tc.execute_workflow(
            SERVICE_ORDER_SYNC_WORKFLOW_TYPE,
            {
                "service_order_id": so_id,
                "target_system": SAP_TARGET_SYSTEM,
                "idempotency_key": wf2_id,
                "correlation_id": wf2_id,
                "parent_wait_timeout_seconds": 5,
            },
            id=wf2_id,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            execution_timeout=timedelta(seconds=30),
        ),
        timeout=20.0,
    )
    p1_ext_id = str(res1.get("external_entity_id", "")) if isinstance(res1, dict) else ""
    p1_skipped = bool(res1.get("skipped_unchanged", False)) if isinstance(res1, dict) else False
    p2_skipped = bool(res2.get("skipped_unchanged", False)) if isinstance(res2, dict) else False
    p2_shape = ""
    det2 = await fetch_workflow_detail(cell, workflow_id=wf2_id, hdr=hdr)
    if det2 is not None:
        ps = det2.get("pipeline_summary")
        if isinstance(ps, dict):
            p2_shape = str(ps.get("stages_shape", ""))

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        is_valid_workflow_outcome(res1)
        and is_valid_workflow_outcome(res2)
        and bool(p1_ext_id)
        and p2_skipped
        and p2_shape == STAGES_SHAPE_3_STEP
        and elapsed_ms <= 30_000.0
    )
    return SlaCheckResult(
        check_id="SCEN-02",
        name="Outbound ERP Sync Matrix (Delivered -> Up-To-Date Skip)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=(
            f"pass1_ext_id={p1_ext_id}, pass1_skipped={p1_skipped}, "
            f"pass2_skipped={p2_skipped}, shape={p2_shape}"
        ),
        metrics={
            "pass1_ext_id": p1_ext_id,
            "pass1_skipped": p1_skipped,
            "pass2_skipped": p2_skipped,
            "pass2_shape": p2_shape,
        },
    )


__all__ = [
    "check_scen1_living_master_data_matrix",
    "check_scen2_outbound_erp_sync_matrix",
]
