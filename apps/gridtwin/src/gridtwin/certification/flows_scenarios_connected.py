"""All-scenario live certification for Connected Async Workflows (SCEN-06)."""

from __future__ import annotations

import asyncio
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from gridtwin.certification.client import (
    SAP_WEBHOOK_SECRET_REF,
    LiveCellClient,
    OperatorRole,
)
from gridtwin.certification.exhaustive_bootstrap import (
    build_profile_read_payload,
    ensure_zonos_bound_meter,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import (
    STAGES_SHAPE_3_STEP,
    fetch_workflow_detail,
    gridtwin_admin_headers,
)
from seedwork import utc_now

ZONOS_CALLBACK_WEBHOOK_SLUG = "gridtwin-zonos-profile-callbacks"
_WEBHOOK_VERIFICATION_HMAC = "HMAC_SHA256"
_WEBHOOK_SEMANTIC_COMMAND = "COMMAND"
_WEBHOOK_DISPATCH_START = "START_WORKFLOW"
_ASYNC_MODE_NORMAL = "NORMAL"
_ASYNC_MODE_SYNC = "SYNC"
_PROFILE_INSTANTANEOUS = "INSTANTANEOUS_PROFILE"
_DEST_METER = "Meter"
_DEST_HESDB = "HESDB"
_STATUS_COMPLETED = "COMPLETED"
_STATUS_SUCCESS = "SUCCESS"
_PROFILE_SPECS: tuple[tuple[str, str], ...] = (
    ("instantaneous", "Instantaneous"),
    ("daily_load", "DailyLoad"),
    ("delta_load", "DeltaLoad"),
    ("billing", "Billing"),
)
_ZONOS_CALLBACK_ROUTES: tuple[tuple[str, str], ...] = tuple(
    (
        f"profile.read.{slug}.{dest_slug}.response",
        f"energy.{camel}{dest_camel}ProfileResponseWorkflow",
    )
    for slug, camel in _PROFILE_SPECS
    for dest_slug, dest_camel in (("hesdb", "Hesdb"), ("meter", "Meter"))
)
_EXPECTED_CONNECTED_GROUPS: frozenset[str] = frozenset(
    f"profile-read-{slug.replace('_', '-')}-{dest}"
    for slug, _ in _PROFILE_SPECS
    for dest in ("hesdb", "meter")
)


@dataclass(frozen=True)
class _ConnectedFlowProbeResult:
    batch_completed: bool
    hes_job_id: str
    parent_tree_ok: bool
    child_tree_ok: bool
    child_enriched_ok: bool
    lineage_hit_ok: bool

    @property
    def passed(self) -> bool:
        return (
            self.batch_completed
            and bool(self.hes_job_id)
            and self.parent_tree_ok
            and self.child_tree_ok
            and self.child_enriched_ok
            and self.lineage_hit_ok
        )


async def _find_active_zonos_connection_id(cell: LiveCellClient, hdr: dict[str, str]) -> str:
    resp = await cell.http.get(f"{cell.config.api_base_url}/api/v1/connections", headers=hdr)
    resp.raise_for_status()
    for item in resp.json().get("items", []):
        spec = item.get("connection", {})
        if (
            str(spec.get("category", "")).upper() == "HES"
            and str(spec.get("vendor", "")).lower() == "zonos"
            and str(spec.get("status", "")).upper() == "ACTIVE"
        ):
            return str(spec["id"])
    raise RuntimeError("No active ZONOS HES connection found in live cell.")


async def _ensure_zonos_callback_webhook_endpoint(
    cell: LiveCellClient, *, admin_hdr: dict[str, str], zonos_conn_id: str
) -> str:
    api = cell.config.api_base_url
    resp = await cell.http.get(f"{api}/api/v1/webhook-endpoints", headers=admin_hdr)
    resp.raise_for_status()
    items = resp.json().get("items", [])
    existing = next(
        (ep for ep in items if ep.get("endpoint_slug") == ZONOS_CALLBACK_WEBHOOK_SLUG), None
    )
    if existing is None:
        create_resp = await cell.http.post(
            f"{api}/api/v1/webhook-endpoints",
            headers=admin_hdr,
            json={
                "endpoint_slug": ZONOS_CALLBACK_WEBHOOK_SLUG,
                "name": "GridTwin ZONOS Profile Callbacks",
                "verification_strategy": _WEBHOOK_VERIFICATION_HMAC,
                "primary_secret_ref": SAP_WEBHOOK_SECRET_REF,
                "description": "Async HES profile read callbacks from GridTwin ZONOS simulator.",
                "bound_connection_id": zonos_conn_id,
            },
        )
        create_resp.raise_for_status()
        existing = create_resp.json()
    ep_id = str(existing["id"])
    active = {
        (str(r.get("event_pattern", "")), str(r.get("target_ref", "")))
        for r in existing.get("event_routes", [])
        if r.get("is_active")
    }
    for priority, (event_pattern, wf_type) in enumerate(_ZONOS_CALLBACK_ROUTES, start=10):
        if (event_pattern, wf_type) in active:
            continue
        r_resp = await cell.http.post(
            f"{api}/api/v1/webhook-endpoints/{ep_id}/routes",
            headers=admin_hdr,
            json={
                "event_pattern": event_pattern,
                "payload_semantic": _WEBHOOK_SEMANTIC_COMMAND,
                "dispatch_mode": _WEBHOOK_DISPATCH_START,
                "target_ref": wf_type,
                "priority": priority,
                "is_active": True,
            },
        )
        r_resp.raise_for_status()
    return ep_id


async def _fetch_workflow_links(
    cell: LiveCellClient, *, workflow_id: str, hdr: dict[str, str]
) -> dict[str, object]:
    enc_wf = "/".join(urllib.parse.quote(seg, safe="") for seg in workflow_id.split("/"))
    resp = await cell.http.get(
        f"{cell.config.api_base_url}/api/v1/workflows/{enc_wf}/links", headers=hdr
    )
    body = resp.json() if resp.status_code == 200 else None
    return body if isinstance(body, dict) else {}


async def _run_connected_profile_probe(
    cell: LiveCellClient,
    *,
    req_id: str,
    device_id: str,
    command_to: str,
    now: datetime,
    admin_hdr: dict[str, str],
    op_hdr: dict[str, str],
) -> _ConnectedFlowProbeResult:
    api = cell.config.api_base_url
    payload = build_profile_read_payload(
        request_id=req_id,
        device_id=device_id,
        profile_name=_PROFILE_INSTANTANEOUS,
        command_to=command_to,
        now_utc=now,
        utility_timezone=cell.config.utility_timezone,
        retry_count="1",
    )
    submit_resp = await cell.http.post(
        f"{api}/api/v1/cmd/bulk/profile/async", headers=op_hdr, json=payload
    )
    parent_wf_id, child_wf_id, hes_job_id, batch_completed = "", "", "", False
    if submit_resp.status_code == 202:
        for _ in range(80):
            row = await cell.fetch_first_row(
                "SELECT b.temporal_workflow_id AS parent_wf_id, b.status AS batch_status, "
                "c.status AS cmd_status, c.hes_job_id, c.records_published, c.delivery_ledger_id "
                "FROM profile_read_batches b JOIN profile_read_commands c ON c.batch_id = b.id "
                "WHERE b.request_id = :rid",
                {"rid": req_id},
            )
            if row is not None:
                parent_wf_id = str(row["parent_wf_id"]) if row.get("parent_wf_id") else parent_wf_id
                hes_job_id = str(row["hes_job_id"]) if row.get("hes_job_id") else hes_job_id
                if (
                    str(row.get("batch_status")) == _STATUS_COMPLETED
                    and str(row.get("cmd_status")) == _STATUS_SUCCESS
                    and int(str(row.get("records_published") or 0)) >= 1
                    and row.get("delivery_ledger_id") is not None
                ):
                    batch_completed = True
                    link_row = await cell.fetch_first_row(
                        "SELECT child_workflow_id, status FROM platform_workflow_links "
                        "WHERE parent_workflow_id = :pwf AND child_workflow_id IS NOT NULL "
                        "ORDER BY created_at_utc DESC LIMIT 1",
                        {"pwf": parent_wf_id},
                    )
                    if link_row is not None and str(link_row.get("status")) == _STATUS_COMPLETED:
                        child_wf_id = str(link_row["child_workflow_id"])
                        break
            await asyncio.sleep(0.25)

    parent_tree_ok, child_tree_ok, child_enriched_ok = False, False, False
    if parent_wf_id and child_wf_id:
        p_tree = await _fetch_workflow_links(cell, workflow_id=parent_wf_id, hdr=admin_hdr) or {}
        counts, items = p_tree.get("counts"), p_tree.get("items")
        parent_tree_ok = (
            isinstance(counts, dict)
            and int(counts.get("completed", 0)) >= 1
            and isinstance(items, list)
            and any(
                isinstance(i, dict) and i.get("child_workflow_id") == child_wf_id for i in items
            )
        )
        c_tree = await _fetch_workflow_links(cell, workflow_id=child_wf_id, hdr=admin_hdr)
        p_link = c_tree.get("parent_link")
        child_tree_ok = (
            isinstance(p_link, dict) and p_link.get("parent_workflow_id") == parent_wf_id
        )
        c_det = await fetch_workflow_detail(cell, workflow_id=child_wf_id, hdr=admin_hdr) or {}
        ps = c_det.get("pipeline_summary")
        child_enriched_ok = (
            isinstance(ps, dict)
            and str(ps.get("stages_shape", "")) == STAGES_SHAPE_3_STEP
            and c_det.get("raw_event") is not None
            and bool(c_det.get("deliveries"))
        )

    lineage_hit_ok = False
    if hes_job_id:
        lin_resp = await cell.http.get(
            f"{api}/api/v1/lineage/search", headers=admin_hdr, params={"q": f"zonos:{hes_job_id}"}
        )
        wf_links = lin_resp.json().get("workflow_links", []) if lin_resp.status_code == 200 else []
        lineage_hit_ok = isinstance(wf_links, list) and any(
            isinstance(lnk, dict) and lnk.get("parent_workflow_id") == parent_wf_id
            for lnk in wf_links
        )
    return _ConnectedFlowProbeResult(
        batch_completed,
        hes_job_id,
        parent_tree_ok,
        child_tree_ok,
        child_enriched_ok,
        lineage_hit_ok,
    )


async def check_scen6_connected_async_workflows(
    cell: LiveCellClient,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> SlaCheckResult:
    """Verify all 8 catalog groups + live HESDB & Meter 202 ACK -> signed callback -> run tree."""
    t0, now = time.perf_counter(), clock()
    ts = int(now.timestamp())
    api, gt = cell.config.api_base_url, cell.config.gridtwin_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)
    gt_hdr = gridtwin_admin_headers(cell)

    zonos_conn_id = await _find_active_zonos_connection_id(cell, admin_hdr)
    await _ensure_zonos_callback_webhook_endpoint(
        cell, admin_hdr=admin_hdr, zonos_conn_id=zonos_conn_id
    )
    secret = cell.read_secret(SAP_WEBHOOK_SECRET_REF)
    device_id = await ensure_zonos_bound_meter(cell)

    cat_resp = await cell.http.get(f"{api}/api/v1/workflows/catalog", headers=admin_hdr)
    cat_resp.raise_for_status()
    found_groups = {
        str(item["flow_group_key"])
        for item in cat_resp.json().get("items", [])
        if item.get("flow_group_key") and item.get("flow_group_label")
    }
    catalog_tree_ok = _EXPECTED_CONNECTED_GROUPS.issubset(found_groups)

    cfg_resp = await cell.http.put(
        f"{gt}/hes/zonos/twin/async-profile-config",
        headers=gt_hdr,
        json={
            "mode": _ASYNC_MODE_NORMAL,
            "callback_url": f"{api}/api/v1/ingress/{ZONOS_CALLBACK_WEBHOOK_SLUG}",
            "callback_secret": secret,
            "delay_seconds": 0.35,
        },
    )
    cfg_resp.raise_for_status()

    try:
        meter_res = await _run_connected_profile_probe(
            cell,
            req_id=f"CERT-SCEN6-MTR-{ts}",
            device_id=device_id,
            command_to=_DEST_METER,
            now=now,
            admin_hdr=admin_hdr,
            op_hdr=op_hdr,
        )
        hesdb_res = await _run_connected_profile_probe(
            cell,
            req_id=f"CERT-SCEN6-DB-{ts}",
            device_id=device_id,
            command_to=_DEST_HESDB,
            now=now,
            admin_hdr=admin_hdr,
            op_hdr=op_hdr,
        )
    finally:
        await cell.http.put(
            f"{gt}/hes/zonos/twin/async-profile-config",
            headers=gt_hdr,
            json={"mode": _ASYNC_MODE_SYNC},
        )

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = catalog_tree_ok and meter_res.passed and hesdb_res.passed and elapsed_ms <= 30_000.0
    return SlaCheckResult(
        check_id="SCEN-06",
        name="Connected Async Workflows (8 Groups, HESDB & Meter 202 ACK -> Signed Webhook -> Tree)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=(
            f"catalog_groups8={catalog_tree_ok}, meter_ok={meter_res.passed}, "
            f"hesdb_ok={hesdb_res.passed}"
        ),
        metrics={
            "catalog_tree_ok": catalog_tree_ok,
            "meter_passed": meter_res.passed,
            "hesdb_passed": hesdb_res.passed,
            "meter_hes_job_id": meter_res.hes_job_id,
            "hesdb_hes_job_id": hesdb_res.hes_job_id,
        },
    )


__all__ = ["ZONOS_CALLBACK_WEBHOOK_SLUG", "check_scen6_connected_async_workflows"]
