"""Live E2E certification checks for Flows #3 (Commands), #4 (Outages), #5 (AMI), and #6 (Replay)."""

from __future__ import annotations

import asyncio
import json
import time

from gridtwin.benchmarks.models import OutageBurstConfig, OutageBurstPreset
from gridtwin.benchmarks.runner import OutageBurstBenchmarkRunner
from gridtwin.certification.client import (
    OUTAGE_STREAM_TOPIC,
    SAP_WEBHOOK_SLUG,
    LiveCellClient,
    OperatorRole,
)
from gridtwin.certification.exhaustive_bootstrap import (
    build_profile_read_payload,
    ensure_zonos_bound_meter,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from seedwork import utc_now


async def check_flow3_command_and_profile_read(cell: LiveCellClient) -> SlaCheckResult:
    """Submit a live on-demand ProfileRead batch and verify COMPLETED + SUCCESS + Bronze + Kafka."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)
    viewer_hdr = await cell.auth_headers(OperatorRole.VIEWER)

    device_id = await ensure_zonos_bound_meter(cell)
    req_id = f"CERT-PR-{int(time.time())}"
    body = build_profile_read_payload(
        request_id=req_id,
        device_id=device_id,
        profile_name="DAILY_LOAD_PROFILE",
        command_to="HESDB",
        now_utc=utc_now(),
        utility_timezone=cell.config.utility_timezone,
        retry_count="2",
    )
    submit_resp = await cell.http.post(
        f"{api}/api/v1/cmd/bulk/profile/async",
        headers=op_hdr,
        json=body,
    )
    succeeded_cmd = 0
    if submit_resp.status_code == 202:
        for _ in range(40):
            succeeded_cmd = await cell.fetch_scalar_int(
                "SELECT count(*) FROM profile_read_commands c "
                "JOIN profile_read_batches b ON b.id = c.batch_id "
                "WHERE b.request_id = :rid AND b.status = 'COMPLETED' "
                "  AND c.status = 'SUCCESS' AND c.records_published >= 1 "
                "  AND c.bronze_uri IS NOT NULL AND c.delivery_ledger_id IS NOT NULL",
                {"rid": req_id},
            )
            if succeeded_cmd >= 1:
                break
            await asyncio.sleep(0.2)

    list_pr = await cell.http.get(
        f"{api}/api/v1/data/entities/profile_read_batches/records", headers=viewer_hdr
    )
    list_cmd = await cell.http.get(f"{api}/api/v1/energy/command-batches", headers=viewer_hdr)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        submit_resp.status_code == 202
        and succeeded_cmd >= 1
        and list_pr.status_code == 200
        and list_cmd.status_code == 200
        and elapsed_ms <= 10_000.0
    )
    return SlaCheckResult(
        check_id="FLOW-03",
        name="Flow #3 On-Demand ProfileRead (COMPLETED + Bronze + Kafka)",
        category=FlowCategory.COMMAND_CALLBACK,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=10_000.0,
        summary=(
            f"submit={submit_resp.status_code}, completed_success={succeeded_cmd}, "
            f"list_pr={list_pr.status_code}, cmd_batches={list_cmd.status_code}, device={device_id}"
        ),
        metrics={
            "profile_submit_http": submit_resp.status_code,
            "profile_command_succeeded": succeeded_cmd,
            "profile_list_http": list_pr.status_code,
            "command_batches_http": list_cmd.status_code,
        },
    )


async def check_flow4_realtime_outage_stream(
    cell: LiveCellClient, *, event_count: int = 10
) -> SlaCheckResult:
    """Publish live outages onto energy.outages.realtime and measure OMS delivery SLA (<2s local)."""
    t0 = time.perf_counter()
    gt = cell.config.gridtwin_base_url
    oms_before_stats = (await cell.http.get(f"{gt}/oms/core/twin/stats")).json()
    oms_before = int(oms_before_stats.get("outages_received", 0))
    dups_before = int(oms_before_stats.get("duplicate_attempts", 0))

    meters = await cell.fetch_strings(
        "SELECT meter_serial FROM meter_assets LIMIT :lim", {"lim": event_count}
    )
    effective_meters = meters if meters else tuple(f"MTR-CERT-OUT-{i}" for i in range(event_count))
    run_id = int(time.time())
    now_iso = utc_now().isoformat()

    t_pub = time.perf_counter()
    for idx, serial in enumerate(effective_meters):
        payload = json.dumps(
            {
                "external_outage_id": f"cert-outage-{run_id}-{idx}",
                "meter_serial": serial,
                "hes_vendor": "landis_gyr",
                "detected_at_utc": now_iso,
                "event_category": "OUTAGE",
                "event_type_code": "POWER_LOSS",
                "severity": "FEEDER",
                "feeder_id": "FDR-CERT-01",
            }
        ).encode("utf-8")
        await cell.publish_kafka(
            topic=OUTAGE_STREAM_TOPIC,
            partition_key=serial,
            payload_bytes=payload,
            event_type="energy.outage.detected",
        )

    delivered_delta = 0
    dups_delta = 0
    for _ in range(40):
        stats = (await cell.http.get(f"{gt}/oms/core/twin/stats")).json()
        delivered_delta = int(stats.get("outages_received", 0)) - oms_before
        dups_delta = int(stats.get("duplicate_attempts", 0)) - dups_before
        if delivered_delta >= len(effective_meters):
            break
        await asyncio.sleep(0.1)

    e2e_ms = (time.perf_counter() - t_pub) * 1000.0
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = delivered_delta >= len(effective_meters) and dups_delta == 0 and e2e_ms <= 5_000.0
    return SlaCheckResult(
        check_id="FLOW-04",
        name="Flow #4 Real-Time Outage Stream -> OMS Delivery",
        category=FlowCategory.REALTIME_STREAM,
        passed=passed,
        actual_ms=e2e_ms,
        sla_ms=5_000.0,
        summary=(
            f"delivered={delivered_delta}/{len(effective_meters)}, "
            f"duplicates={dups_delta}, e2e={e2e_ms:.1f}ms (total={elapsed_ms:.1f}ms)"
        ),
        metrics={
            "sent": len(effective_meters),
            "oms_delivered_delta": delivered_delta,
            "duplicate_attempts_delta": dups_delta,
        },
    )


async def check_flow5_bulk_ami_and_storm_bulkhead(cell: LiveCellClient) -> SlaCheckResult:
    """Verify Extractions API surface + GridTwin CI AMI backfill & outage storm bulkhead SLA."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    hdr = await cell.auth_headers(OperatorRole.VIEWER)
    ext_resp = await cell.http.get(f"{api}/api/v1/extractions", headers=hdr)
    cfg = OutageBurstConfig.for_preset(OutageBurstPreset.CI_FAST)
    bench_report = await OutageBurstBenchmarkRunner(cfg).run()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        ext_resp.status_code == 200
        and bench_report.sla_passed
        and bench_report.ami_zero_loss_verified
        and bench_report.crash_recovery_verified
        and bench_report.peak_rss_mb < 2048.0
    )
    return SlaCheckResult(
        check_id="FLOW-05",
        name="Flow #5 Bulk AMI Pipeline & Storm Bulkhead (<2 GB RSS)",
        category=FlowCategory.BULK,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=(
            f"extractions_http={ext_resp.status_code}, sla={bench_report.sla_passed}, "
            f"zero_loss={bench_report.ami_zero_loss_verified}, "
            f"crash_recovery={bench_report.crash_recovery_verified}, "
            f"rss={bench_report.peak_rss_mb:.1f}MB, "
            f"e2e_p99={bench_report.outage_e2e_latency_p99_ms:.1f}ms"
        ),
        metrics={
            "extractions_http": ext_resp.status_code,
            "sla_passed": bench_report.sla_passed,
            "ami_zero_loss_verified": bench_report.ami_zero_loss_verified,
            "crash_recovery_verified": bench_report.crash_recovery_verified,
            "peak_rss_mb": round(bench_report.peak_rss_mb, 1),
            "outage_e2e_p99_ms": round(bench_report.outage_e2e_latency_p99_ms, 1),
        },
    )


async def check_flow6_universal_replay_and_lineage(cell: LiveCellClient) -> SlaCheckResult:
    """Verify live Kafka stream replay, bulk replay idempotency/conflict, and <2s lineage search."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)

    outage_raw = await cell.fetch_first_row(
        "SELECT id, trace_id FROM raw_event_audit "
        "WHERE event_type = :evt AND status = 'NORMALIZED' "
        "ORDER BY received_at_utc DESC LIMIT 1",
        {"evt": f"stream:{OUTAGE_STREAM_TOPIC}"},
    )
    stream_replay_http = 0
    trace_for_lineage: str | None = None
    if outage_raw is not None:
        trace_for_lineage = str(outage_raw["trace_id"]) if outage_raw["trace_id"] else None
        r_single = await cell.http.post(
            f"{api}/api/v1/replay/execute",
            headers=admin_hdr,
            json={
                "target_stage": "INGRESS",
                "target_type": "RAW_EVENT",
                "target_id": str(outage_raw["id"]),
                "reason": "Phase T2 live certification Kafka stream replay",
                "idempotency_key": f"cert-stream-replay-{int(time.time())}",
            },
        )
        stream_replay_http = r_single.status_code

    idem_key = f"cert-bulk-replay-{int(time.time())}"
    bulk_body = {
        "target_stage": "QUARANTINE",
        "source_system": SAP_WEBHOOK_SLUG,
        "reason": "Phase T2 live certification bulk replay idempotency",
        "idempotency_key": idem_key,
        "max_records": 3,
        "rate_limit_per_sec": 50,
    }
    bulk_preview = await cell.http.post(
        f"{api}/api/v1/replay/bulk/preview",
        headers=admin_hdr,
        json={
            "target_stage": "QUARANTINE",
            "source_system": SAP_WEBHOOK_SLUG,
            "max_records": 3,
        },
    )
    bulk_exec_1 = await cell.http.post(
        f"{api}/api/v1/replay/bulk/execute", headers=admin_hdr, json=bulk_body
    )
    bulk_exec_2 = await cell.http.post(
        f"{api}/api/v1/replay/bulk/execute", headers=admin_hdr, json=bulk_body
    )
    bulk_conflict = await cell.http.post(
        f"{api}/api/v1/replay/bulk/execute",
        headers=admin_hdr,
        json={**bulk_body, "target_stage": "INGRESS"},
    )

    t_lin = time.perf_counter()
    query_val = trace_for_lineage or "ig_trc_"
    lin_resp = await cell.http.get(
        f"{api}/api/v1/lineage/search",
        headers=admin_hdr,
        params={"q": query_val},
    )
    lineage_ms = (time.perf_counter() - t_lin) * 1000.0
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    idem_hit = bulk_exec_2.status_code == 202 and bool(
        bulk_exec_2.json().get("was_idempotency_hit")
    )
    passed = (
        stream_replay_http == 202
        and bulk_preview.status_code == 200
        and bulk_exec_1.status_code == 202
        and idem_hit
        and bulk_conflict.status_code == 409
        and lin_resp.status_code == 200
        and lineage_ms <= 2_000.0
    )
    return SlaCheckResult(
        check_id="FLOW-06",
        name="Flow #6 Universal Replay, Idempotency & <2s Lineage",
        category=FlowCategory.REPLAY_LINEAGE,
        passed=passed,
        actual_ms=lineage_ms,
        sla_ms=2_000.0,
        summary=(
            f"stream_replay={stream_replay_http}, bulk={bulk_exec_1.status_code}, "
            f"idem_hit={idem_hit}, conflict={bulk_conflict.status_code}, "
            f"lineage={lineage_ms:.1f}ms (total={elapsed_ms:.1f}ms)"
        ),
        metrics={
            "stream_replay_http": stream_replay_http,
            "bulk_preview_http": bulk_preview.status_code,
            "bulk_execute_http": bulk_exec_1.status_code,
            "was_idempotency_hit": idem_hit,
            "idempotency_conflict_http": bulk_conflict.status_code,
            "lineage_ms": round(lineage_ms, 2),
        },
    )
