"""All-scenario live certification for Signed Remote Disconnect Ingress & Oracle MDM Extract."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from datetime import datetime

from gridtwin.certification.client import LiveCellClient, OperatorRole
from gridtwin.certification.exhaustive_bootstrap import (
    build_local_object_store,
    build_profile_read_payload,
    ensure_active_disconnect_policy,
    ensure_zonos_bound_meter,
    is_valid_workflow_outcome,
)
from gridtwin.certification.exhaustive_energy import run_mdm_extract_e2e
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    HEALTH_PROFILE_HEALTHY,
    STAGES_SHAPE_3_STEP,
    dispatch_signed_remote_disconnect_ingress,
    ensure_oracle_mdm_connection,
    fetch_oracle_mdm_batch_count,
    fetch_workflow_detail,
)
from seedwork import utc_now
from temporal import TemporalConnectionConfig, connect_temporal_client


async def check_scen3_remote_disconnect_ingress_and_rules(
    cell: LiveCellClient,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> SlaCheckResult:
    """Verify RemoteDisconnectBatchWorkflow via real signed SAP IS-U webhook ingress & policy rules."""
    t0 = time.perf_counter()
    ts = int(clock().timestamp())
    hdr = await cell.auth_headers(OperatorRole.ADMIN)
    meter_serial = await ensure_zonos_bound_meter(cell)
    policy_key = await ensure_active_disconnect_policy(cell)

    http_status, accepted = await dispatch_signed_remote_disconnect_ingress(
        cell,
        batch_id=f"CERT-SCEN-DISC-{ts}",
        meter_serial=meter_serial,
        policy_key=policy_key,
    )
    raw_event_id = str(accepted.get("raw_event_id") or "")
    trace_id = str(accepted.get("trace_id") or "")
    wf_id = str(accepted.get("workflow_id") or "")

    outcome: object = None
    if http_status == 202 and wf_id:
        tc = await connect_temporal_client(
            TemporalConnectionConfig(
                target_host=cell.config.temporal_address,
                namespace=cell.config.temporal_namespace,
            )
        )
        outcome = await asyncio.wait_for(
            tc.get_workflow_handle(wf_id).result(),
            timeout=25.0,
        )

    raw_rows = (
        await cell.fetch_scalar_int(
            "SELECT count(*) FROM raw_event_audit WHERE id = :rid",
            {"rid": raw_event_id},
        )
        if raw_event_id
        else 0
    )
    cmd_rows = (
        await cell.fetch_scalar_int(
            "SELECT count(*) FROM device_commands c "
            "JOIN device_command_batches b ON b.id = c.batch_id "
            "WHERE b.temporal_workflow_id = :wid",
            {"wid": wf_id},
        )
        if wf_id
        else 0
    )
    stages_shape = ""
    has_raw_event = False
    if wf_id:
        det = await fetch_workflow_detail(cell, workflow_id=wf_id, hdr=hdr)
        if det is not None:
            ps = det.get("pipeline_summary")
            if isinstance(ps, dict):
                stages_shape = str(ps.get("stages_shape", ""))
            has_raw_event = det.get("raw_event") is not None

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        http_status == 202
        and bool(trace_id)
        and is_valid_workflow_outcome(outcome)
        and raw_rows == 1
        and cmd_rows >= 1
        and stages_shape == STAGES_SHAPE_3_STEP
        and has_raw_event
        and elapsed_ms <= 30_000.0
    )
    return SlaCheckResult(
        check_id="SCEN-03",
        name="Remote Disconnect via Real Signed Ingress & Policy Rules",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=(
            f"ingress={http_status}, raw_audit={raw_rows}, commands={cmd_rows}, "
            f"shape={stages_shape}, raw_event_bound={has_raw_event}"
        ),
        metrics={
            "ingress_http": http_status,
            "raw_audit_rows": raw_rows,
            "command_rows": cmd_rows,
            "stages_shape": stages_shape,
            "raw_event_bound": has_raw_event,
        },
    )


async def check_scen4_oracle_mdm_and_extract_matrix(
    cell: LiveCellClient,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> SlaCheckResult:
    """Verify Oracle MDM connection health, live HES->MDM delivery receipt, and negative ProfileRead."""
    t0 = time.perf_counter()
    now = clock()
    ts = int(now.timestamp())
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)

    mdm_conn_id, mdm_test_status = await ensure_oracle_mdm_connection(cell)
    mdm_before = await fetch_oracle_mdm_batch_count(cell)
    meter_serial = await ensure_zonos_bound_meter(cell)
    store = build_local_object_store()
    extract_ok = await run_mdm_extract_e2e(cell, store, meter_serial=meter_serial, now=now, ts=ts)
    mdm_after = await fetch_oracle_mdm_batch_count(cell)
    mdm_delta = mdm_after - mdm_before

    # Negative ProfileRead: unknown meter serial must fail cleanly (no HTTP 500)
    bad_payload = build_profile_read_payload(
        request_id=f"REQ-NEG-{ts}",
        device_id=f"MTR-UNKNOWN-SCEN-{ts}",
        profile_name="BILLING_PROFILE",
        command_to="HES",
        now_utc=now,
        utility_timezone=cell.config.utility_timezone,
    )
    neg_resp = await cell.http.post(
        f"{cell.config.api_base_url}/api/v1/cmd/bulk/profile/async",
        headers=op_hdr,
        json=bad_payload,
    )
    neg_clean = neg_resp.status_code in {202, 400, 404, 422}

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        bool(mdm_conn_id)
        and mdm_test_status == HEALTH_PROFILE_HEALTHY
        and extract_ok
        and mdm_delta >= 1
        and neg_clean
        and elapsed_ms <= 35_000.0
    )
    return SlaCheckResult(
        check_id="SCEN-04",
        name="Oracle MDM Health, Live HES->MDM Delivery & Negative ProfileRead",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=35_000.0,
        summary=(
            f"oracle_mdm={mdm_test_status}, extract={extract_ok}, "
            f"mdm_batches_delta={mdm_delta}, unknown_meter_http={neg_resp.status_code}"
        ),
        metrics={
            "oracle_mdm_status": mdm_test_status,
            "extract_completed": extract_ok,
            "mdm_batches_delta": mdm_delta,
            "unknown_meter_http": neg_resp.status_code,
        },
    )


__all__ = [
    "check_scen3_remote_disconnect_ingress_and_rules",
    "check_scen4_oracle_mdm_and_extract_matrix",
]
