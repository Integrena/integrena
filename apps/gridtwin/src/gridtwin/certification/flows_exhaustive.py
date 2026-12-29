"""Exhaustive 21/21 live workflow & pipeline certification (ProfileReads + Notifications)."""

from __future__ import annotations

import asyncio
import time

from gridtwin.certification.client import LiveCellClient, OperatorRole
from gridtwin.certification.exhaustive_bootstrap import (
    build_profile_read_payload,
    ensure_zonos_bound_meter,
    is_valid_workflow_outcome,
)
from gridtwin.certification.exhaustive_energy import check_exhaustive_remaining_energy_workflows
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from seedwork import utc_now
from temporal import TemporalConnectionConfig, connect_temporal_client

ALL_PROFILE_READ_SPECS: tuple[tuple[str, str, str], ...] = (
    ("INSTANTANEOUS_PROFILE", "HESDB", "energy.InstantaneousHesdbProfileReadWorkflow"),
    ("INSTANTANEOUS_PROFILE", "Meter", "energy.InstantaneousMeterProfileReadWorkflow"),
    ("DAILY_LOAD_PROFILE", "HESDB", "energy.DailyLoadHesdbProfileReadWorkflow"),
    ("DAILY_LOAD_PROFILE", "Meter", "energy.DailyLoadMeterProfileReadWorkflow"),
    ("DELTA_LOAD_PROFILE", "HESDB", "energy.DeltaLoadHesdbProfileReadWorkflow"),
    ("DELTA_LOAD_PROFILE", "Meter", "energy.DeltaLoadMeterProfileReadWorkflow"),
    ("BILLING_PROFILE", "HESDB", "energy.BillingHesdbProfileReadWorkflow"),
    ("BILLING_PROFILE", "Meter", "energy.BillingMeterProfileReadWorkflow"),
)


async def check_exhaustive_all_8_profile_reads(cell: LiveCellClient) -> SlaCheckResult:
    """Trigger all 8 ProfileRead workflows live and assert COMPLETED + SUCCESS + Bronze + Kafka."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)
    device_id = await ensure_zonos_bound_meter(cell)
    now = utc_now()
    ts = int(time.time())

    async def _submit(idx: int, profile_name: str, command_to: str) -> int:
        body = build_profile_read_payload(
            request_id=f"CERT-EXH-PR-{ts}-{idx}",
            device_id=device_id,
            profile_name=profile_name,
            command_to=command_to,
            now_utc=now,
            utility_timezone=cell.config.utility_timezone,
        )
        resp = await cell.http.post(
            f"{api}/api/v1/cmd/bulk/profile/async", headers=op_hdr, json=body
        )
        return resp.status_code

    statuses = await asyncio.gather(
        *(_submit(i, prof, target) for i, (prof, target, _wf) in enumerate(ALL_PROFILE_READ_SPECS))
    )
    accepted = sum(1 for s in statuses if s == 202)
    total = len(ALL_PROFILE_READ_SPECS)

    completed_batches = 0
    succeeded_cmds = 0
    total_records = 0
    for _ in range(60):
        completed_batches = await cell.fetch_scalar_int(
            "SELECT count(*) FROM profile_read_batches "
            "WHERE request_id LIKE :pat AND status = 'COMPLETED'",
            {"pat": f"CERT-EXH-PR-{ts}-%"},
        )
        succeeded_cmds = await cell.fetch_scalar_int(
            "SELECT count(*) FROM profile_read_commands c "
            "JOIN profile_read_batches b ON b.id = c.batch_id "
            "WHERE b.request_id LIKE :pat AND c.status = 'SUCCESS' "
            "  AND c.records_published >= 1 AND c.bronze_uri IS NOT NULL "
            "  AND c.delivery_ledger_id IS NOT NULL",
            {"pat": f"CERT-EXH-PR-{ts}-%"},
        )
        if completed_batches >= total and succeeded_cmds >= total:
            total_records = await cell.fetch_scalar_int(
                "SELECT COALESCE(SUM(c.records_published), 0) FROM profile_read_commands c "
                "JOIN profile_read_batches b ON b.id = c.batch_id WHERE b.request_id LIKE :pat",
                {"pat": f"CERT-EXH-PR-{ts}-%"},
            )
            break
        await asyncio.sleep(0.25)

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        accepted == total
        and completed_batches == total
        and succeeded_cmds == total
        and total_records >= total
        and elapsed_ms <= 20_000.0
    )
    return SlaCheckResult(
        check_id="EXH-01",
        name="All 8 ProfileRead Temporal Workflows (COMPLETED + Bronze + Kafka)",
        category=FlowCategory.EXHAUSTIVE_WORKFLOWS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=20_000.0,
        summary=(
            f"accepted_202={accepted}/{total}, completed={completed_batches}/{total}, "
            f"succeeded_with_bronze_kafka={succeeded_cmds}/{total}, captures={total_records}, "
            f"device={device_id}"
        ),
        metrics={
            "profile_workflows_accepted": accepted,
            "profile_workflows_completed": completed_batches,
            "profile_commands_succeeded": succeeded_cmds,
            "profile_captures_published": total_records,
            "profile_workflows_total": total,
        },
    )


async def check_exhaustive_notification_workflows(cell: LiveCellClient) -> SlaCheckResult:
    """Trigger Standard & Critical Notification workflows AND await both to COMPLETED in Temporal."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)

    r_info, r_crit = await asyncio.gather(
        cell.http.post(
            f"{api}/api/v1/notifications/test",
            headers=admin_hdr,
            json={
                "event_type": "certification.exhaustive.info",
                "severity": "INFO",
                "title": "Exhaustive Standard Dispatch",
                "summary": "Live probe of platform.NotificationDispatchWorkflow",
            },
        ),
        cell.http.post(
            f"{api}/api/v1/notifications/test",
            headers=admin_hdr,
            json={
                "event_type": "certification.exhaustive.critical",
                "severity": "CRITICAL",
                "title": "Exhaustive Critical Dispatch",
                "summary": "Live probe of platform.CriticalNotificationDispatchWorkflow",
            },
        ),
    )
    info_wf = str(r_info.json().get("workflow_id", "")) if r_info.status_code == 202 else ""
    crit_wf = str(r_crit.json().get("workflow_id", "")) if r_crit.status_code == 202 else ""

    completed_both = False
    if info_wf and crit_wf and info_wf != crit_wf:
        tc = await connect_temporal_client(
            TemporalConnectionConfig(
                target_host=cell.config.temporal_address,
                namespace=cell.config.temporal_namespace,
            )
        )
        res_info, res_crit = await asyncio.wait_for(
            asyncio.gather(
                tc.get_workflow_handle(info_wf).result(),
                tc.get_workflow_handle(crit_wf).result(),
            ),
            timeout=15.0,
        )
        completed_both = is_valid_workflow_outcome(res_info) and is_valid_workflow_outcome(res_crit)

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        r_info.status_code == 202
        and r_crit.status_code == 202
        and completed_both
        and elapsed_ms <= 15_000.0
    )
    return SlaCheckResult(
        check_id="EXH-02",
        name="Both Platform Notification Workflows (Standard & Critical COMPLETED)",
        category=FlowCategory.EXHAUSTIVE_WORKFLOWS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=15_000.0,
        summary=f"info={r_info.status_code}, critical={r_crit.status_code}, completed={completed_both}",
        metrics={
            "standard_http": r_info.status_code,
            "critical_http": r_crit.status_code,
            "both_completed": completed_both,
        },
    )


__all__ = [
    "ALL_PROFILE_READ_SPECS",
    "check_exhaustive_all_8_profile_reads",
    "check_exhaustive_notification_workflows",
    "check_exhaustive_remaining_energy_workflows",
]
