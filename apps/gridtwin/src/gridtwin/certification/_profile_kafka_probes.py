"""Live E2E & Support Observability certification for Profile Read Kafka Step 2 (SCEN-07)."""

from __future__ import annotations

import asyncio
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime

from gridtwin.certification.client import LiveCellClient
from gridtwin.certification.exhaustive_bootstrap import (
    build_profile_read_payload,
)
from gridtwin.certification.scenario_bootstrap import (
    fetch_workflow_detail,
)

_PROFILE_SPECS: tuple[tuple[str, str, str], ...] = (
    ("INSTANTANEOUS_PROFILE", "HESDB", "energy.InstantaneousHesdbProfileKafkaStream"),
    ("INSTANTANEOUS_PROFILE", "Meter", "energy.InstantaneousMeterProfileKafkaStream"),
    ("DAILY_LOAD_PROFILE", "HESDB", "energy.DailyLoadHesdbProfileKafkaStream"),
    ("DAILY_LOAD_PROFILE", "Meter", "energy.DailyLoadMeterProfileKafkaStream"),
    ("DELTA_LOAD_PROFILE", "HESDB", "energy.DeltaLoadHesdbProfileKafkaStream"),
    ("DELTA_LOAD_PROFILE", "Meter", "energy.DeltaLoadMeterProfileKafkaStream"),
    ("BILLING_PROFILE", "HESDB", "energy.BillingHesdbProfileKafkaStream"),
    ("BILLING_PROFILE", "Meter", "energy.BillingMeterProfileKafkaStream"),
)
_KAFKA_CALLBACK_TOPIC = "hes.profile_read.responses"


@dataclass(frozen=True)
class _KafkaProfileProbeOutcome:
    profile_name: str
    command_to: str
    workflow_type: str
    batch_completed: bool
    parent_wf_id: str
    child_trace_id: str
    hes_job_id: str
    raw_event_id: str
    search_ms: float
    hydrated_ok: bool
    cold_archived_ok: bool
    runs_list_ok: bool
    replay_ok: bool


async def _poll_profile_completion(
    cell: LiveCellClient, *, req_id: str, timeout_s: float = 20.0
) -> tuple[bool, str, str, str, str]:
    deadline = time.perf_counter() + timeout_s
    parent_wf, child_trace, hes_job, raw_id = "", "", "", ""
    while time.perf_counter() < deadline:
        row = await cell.fetch_first_row(
            "SELECT b.temporal_workflow_id AS parent_wf_id, b.status AS batch_status, "
            "c.status AS cmd_status, c.hes_job_id, c.records_published, c.delivery_ledger_id "
            "FROM profile_read_batches b JOIN profile_read_commands c ON c.batch_id = b.id "
            "WHERE b.request_id = :rid",
            {"rid": req_id},
        )
        if row is not None:
            parent_wf = str(row["parent_wf_id"] or parent_wf)
            hes_job = str(row["hes_job_id"] or hes_job)
            if (
                str(row.get("batch_status")) == "COMPLETED"
                and str(row.get("cmd_status")) == "SUCCESS"
                and int(str(row.get("records_published") or 0)) >= 1
                and row.get("delivery_ledger_id") is not None
            ):
                link = await cell.fetch_first_row(
                    "SELECT child_workflow_id, child_trace_id, status FROM platform_workflow_links "
                    "WHERE parent_workflow_id = :pwf AND child_workflow_id IS NOT NULL "
                    "ORDER BY created_at_utc DESC LIMIT 1",
                    {"pwf": parent_wf},
                )
                if link is not None and str(link.get("status")) == "COMPLETED":
                    child_trace = str(link["child_trace_id"] or link["child_workflow_id"])
                    raw_row = await cell.fetch_first_row(
                        "SELECT id FROM raw_event_audit WHERE trace_id = :tid LIMIT 1",
                        {"tid": child_trace},
                    )
                    raw_id = str(raw_row["id"]) if raw_row is not None else ""
                    return True, parent_wf, child_trace, hes_job, raw_id
        await asyncio.sleep(0.25)
    return False, parent_wf, child_trace, hes_job, raw_id


async def _wait_cold_archive(
    cell: LiveCellClient, *, trace_id: str, timeout_s: float = 8.0
) -> bool:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        row = await cell.fetch_first_row(
            "SELECT bronze_uri, bronze_byte_length FROM raw_event_audit WHERE trace_id = :tid",
            {"tid": trace_id},
        )
        if (
            row is not None
            and row.get("bronze_uri")
            and int(str(row.get("bronze_byte_length") or 0)) > 0
        ):
            return True
        await asyncio.sleep(0.3)
    return False


async def _verify_replay_and_link(
    cell: LiveCellClient,
    *,
    raw_event_id: str,
    parent_wf_id: str,
    orig_trace_id: str,
    admin_hdr: dict[str, str],
) -> bool:
    api = cell.config.api_base_url
    resp = await cell.http.post(
        f"{api}/api/v1/replay/execute",
        headers=admin_hdr,
        json={
            "target_stage": "INGRESS",
            "target_type": "RAW_EVENT",
            "target_id": raw_event_id,
            "reason": "SCEN-07 live surgical replay certification",
            "original_trace_id": orig_trace_id,
        },
    )
    if resp.status_code != 202:
        return False
    replay_trace_id = str(resp.json().get("trace_id", ""))
    if not replay_trace_id:
        return False
    enc_wf = "/".join(urllib.parse.quote(s, safe="") for s in parent_wf_id.split("/"))
    for _ in range(40):
        links_resp = await cell.http.get(
            f"{api}/api/v1/workflows/{enc_wf}/links", headers=admin_hdr
        )
        if links_resp.status_code == 200:
            items = links_resp.json().get("items", [])
            if any(
                isinstance(it, dict)
                and it.get("link_kind") == "REPLAY"
                and it.get("child_workflow_id") == replay_trace_id
                for it in items
            ):
                return True
        await asyncio.sleep(0.25)
    return False


async def _probe_single_kafka_profile(
    cell: LiveCellClient,
    *,
    profile_name: str,
    command_to: str,
    workflow_type: str,
    req_id: str,
    device_id: str,
    now: datetime,
    admin_hdr: dict[str, str],
    op_hdr: dict[str, str],
    run_full_obs_checks: bool,
) -> _KafkaProfileProbeOutcome:
    api = cell.config.api_base_url
    payload = build_profile_read_payload(
        request_id=req_id,
        device_id=device_id,
        profile_name=profile_name,
        command_to=command_to,
        now_utc=now,
        utility_timezone=cell.config.utility_timezone,
        retry_count="1",
    )
    submit = await cell.http.post(
        f"{api}/api/v1/cmd/bulk/profile/async", headers=op_hdr, json=payload
    )
    if submit.status_code != 202:
        return _KafkaProfileProbeOutcome(
            profile_name,
            command_to,
            workflow_type,
            False,
            "",
            "",
            "",
            "",
            0.0,
            False,
            False,
            False,
            False,
        )
    ok, parent_wf, child_trace, hes_job, raw_id = await _poll_profile_completion(
        cell, req_id=req_id
    )
    if not ok:
        return _KafkaProfileProbeOutcome(
            profile_name,
            command_to,
            workflow_type,
            False,
            parent_wf,
            child_trace,
            hes_job,
            raw_id,
            0.0,
            False,
            False,
            False,
            False,
        )
    if not run_full_obs_checks:
        return _KafkaProfileProbeOutcome(
            profile_name,
            command_to,
            workflow_type,
            True,
            parent_wf,
            child_trace,
            hes_job,
            raw_id,
            0.0,
            True,
            True,
            True,
            True,
        )

    # 1. Support search < 2s by hesJobId
    ts0 = time.perf_counter()
    lin_resp = await cell.http.get(
        f"{api}/api/v1/lineage/search", headers=admin_hdr, params={"q": f"zonos:{hes_job}"}
    )
    search_ms = (time.perf_counter() - ts0) * 1000.0
    search_ok = lin_resp.status_code == 200 and search_ms <= 2_000.0

    # 2. Runs list for STREAM_DIRECT workflow type (zero Temporal RPCs)
    runs_resp = await cell.http.get(
        f"{api}/api/v1/workflows",
        headers=admin_hdr,
        params={"workflow_type": workflow_type, "limit": 10},
    )
    runs_items = runs_resp.json().get("items", []) if runs_resp.status_code == 200 else []
    runs_list_ok = any(
        isinstance(it, dict) and it.get("workflow_id") == child_trace for it in runs_items
    )

    # 3. Step-1 Support Detail (MDM Request + 202 Response AND HES Request + 202 Sync ACK)
    step1_det = await fetch_workflow_detail(cell, workflow_id=parent_wf, hdr=admin_hdr) or {}
    s1_raw = step1_det.get("raw_event")
    s1_dlvs = step1_det.get("deliveries")
    s1_first_dlv = s1_dlvs[0] if isinstance(s1_dlvs, list) and s1_dlvs else None
    step1_obs_ok = (
        isinstance(s1_raw, dict)
        and isinstance(s1_raw.get("request_payload_json"), dict)
        and isinstance(s1_raw.get("response_payload_json"), dict)
        and s1_raw.get("http_status_code") == 202
        and isinstance(s1_first_dlv, dict)
        and isinstance(s1_first_dlv.get("request_payload_json"), dict)
        and isinstance(s1_first_dlv.get("response_payload_json"), dict)
        and s1_first_dlv.get("http_status_code") == 202
    )

    # 3b. Step-2 Day-0 Live Hydrated Detail (Inbound HES Callback + Outbound MDM Kafka bytes)
    det_hot = await fetch_workflow_detail(cell, workflow_id=child_trace, hdr=admin_hdr) or {}
    raw_ev = det_hot.get("raw_event")
    raw_dlvs = det_hot.get("deliveries")
    dlvs = raw_dlvs if isinstance(raw_dlvs, list) else []
    first_dlv = dlvs[0] if dlvs else None
    hydrated_hot_ok = (
        search_ok
        and step1_obs_ok
        and isinstance(raw_ev, dict)
        and raw_ev.get("request_payload_json") is not None
        and isinstance(first_dlv, dict)
        and first_dlv.get("request_payload_json") is not None
    )

    # 4. Wait for audit-archiver .igb cold bundle backfill & re-read via O(1) byte range
    cold_ok = await _wait_cold_archive(cell, trace_id=child_trace)
    if cold_ok:
        det_cold = await fetch_workflow_detail(cell, workflow_id=child_trace, hdr=admin_hdr) or {}
        raw_cold = det_cold.get("raw_event")
        expected_hot_json = raw_ev.get("request_payload_json") if isinstance(raw_ev, dict) else None
        cold_ok = (
            isinstance(raw_cold, dict)
            and raw_cold.get("payload_read_source") == "COLD_OBJECT_RANGE"
            and raw_cold.get("request_payload_json") == expected_hot_json
        )

    # 5. 1-Click Surgical Replay -> appends REPLAY link under Step 1
    replay_ok = (
        await _verify_replay_and_link(
            cell,
            raw_event_id=raw_id,
            parent_wf_id=parent_wf,
            orig_trace_id=child_trace,
            admin_hdr=admin_hdr,
        )
        if raw_id
        else False
    )
    return _KafkaProfileProbeOutcome(
        profile_name,
        command_to,
        workflow_type,
        True,
        parent_wf,
        child_trace,
        hes_job,
        raw_id,
        search_ms,
        hydrated_hot_ok,
        cold_ok,
        runs_list_ok,
        replay_ok,
    )
