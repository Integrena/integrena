"""Application-layer chaos probes (GridTwin CIS/OMS faults, poison-pill Quarantine, idempotency)."""

from __future__ import annotations

import asyncio
import json
import time

from gridtwin.benchmarks import (
    OutageBurstBenchmarkRunner,
    OutageBurstConfig,
    OutageBurstPreset,
)
from gridtwin.certification.client import (
    OUTAGE_STREAM_TOPIC,
    SAP_CONNECTION_SLUG,
    SAP_WEBHOOK_SECRET_REF,
    SAP_WEBHOOK_SLUG,
    LiveCellClient,
    OperatorRole,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from seedwork import utc_now


def _gridtwin_headers(cell: LiveCellClient) -> dict[str, str]:
    token = cell.config.gridtwin_admin_token.strip()
    return {"Authorization": f"Bearer {token}"} if token else {}


async def _find_gridtwin_component_id(cell: LiveCellClient, *, kind: str) -> str | None:
    resp = await cell.http.get(f"{cell.config.gridtwin_base_url}/twin/components")
    if resp.status_code != 200:
        return None
    for item in resp.json().get("components", []):
        if isinstance(item, dict) and str(item.get("kind", "")).upper() == kind.upper():
            comp_id = item.get("component_id")
            if isinstance(comp_id, str) and comp_id:
                return comp_id
    return None


async def _find_sap_connection_id(cell: LiveCellClient, admin_hdr: dict[str, str]) -> str | None:
    resp = await cell.http.get(f"{cell.config.api_base_url}/api/v1/connections", headers=admin_hdr)
    if resp.status_code != 200:
        return None
    for item in resp.json().get("items", []):
        conn = item.get("connection", {}) if isinstance(item, dict) else {}
        if conn.get("slug") == SAP_CONNECTION_SLUG:
            return str(conn.get("id", "")) or None
    return None


async def check_r1_gridtwin_external_fault(cell: LiveCellClient) -> SlaCheckResult:
    """R-*: Set CIS FAULTED, probe Integrena connection test (no 500), restore & prove recovery."""
    t0 = time.perf_counter()
    gt = cell.config.gridtwin_base_url
    api = cell.config.api_base_url
    gt_headers = _gridtwin_headers(cell)
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    comp_id = await _find_gridtwin_component_id(cell, kind="CIS") or "cis_sap_isu"
    conn_id = await _find_sap_connection_id(cell, admin_hdr)

    faulted_http = 0
    health_during_fault = 0
    fault_probe_http = 0
    fault_probe_status = "UNKNOWN"
    restored_http = 0
    recovery_probe_status = "UNKNOWN"
    try:
        r_fault = await cell.http.patch(
            f"{gt}/twin/components/{comp_id}",
            headers=gt_headers,
            json={"health_profile": "FAULTED"},
        )
        faulted_http = r_fault.status_code
        health_during_fault = (await cell.http.get(f"{api}/healthz")).status_code
        if conn_id is not None:
            r_probe = await cell.http.post(
                f"{api}/api/v1/connections/{conn_id}/test", headers=admin_hdr
            )
            fault_probe_http = r_probe.status_code
            if r_probe.status_code == 200:
                fault_probe_status = str(r_probe.json().get("status", "UNKNOWN"))
    finally:
        r_restore = await cell.http.patch(
            f"{gt}/twin/components/{comp_id}",
            headers=gt_headers,
            json={"health_profile": "HEALTHY"},
        )
        restored_http = r_restore.status_code

    if conn_id is not None:
        r_rec = await cell.http.post(f"{api}/api/v1/connections/{conn_id}/test", headers=admin_hdr)
        if r_rec.status_code == 200:
            recovery_probe_status = str(r_rec.json().get("status", "UNKNOWN"))

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        faulted_http == 200
        and health_during_fault == 200
        and conn_id is not None
        and 200 <= fault_probe_http < 500
        and fault_probe_status != "HEALTHY"
        and restored_http == 200
        and recovery_probe_status == "HEALTHY"
    )
    return SlaCheckResult(
        check_id="CHAOS-R1",
        name="R-* External CIS FAULTED -> Live Connection Probe & Recovery",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed and elapsed_ms <= 25_000.0,
        actual_ms=elapsed_ms,
        sla_ms=25_000.0,
        summary=(
            f"comp={comp_id}, fault_probe={fault_probe_status}({fault_probe_http}), "
            f"api_healthz={health_during_fault}, recovered={recovery_probe_status}"
        ),
        metrics={
            "component_id": comp_id,
            "fault_probe_http": fault_probe_http,
            "fault_probe_status": fault_probe_status,
            "api_healthz_http": health_during_fault,
            "recovery_probe_status": recovery_probe_status,
        },
    )


async def check_k1_kafka_poison_and_crash_recovery(cell: LiveCellClient) -> SlaCheckResult:
    """K-*/A-*: Prove poison-pill Quarantine + survivor persistence + crash-before-commit safety."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    secret = cell.read_secret(SAP_WEBHOOK_SECRET_REF)
    ts = int(time.time())
    quar_before = await cell.fetch_scalar_int(
        "SELECT count(*) FROM raw_event_audit "
        "WHERE source_system = :src AND status = 'QUARANTINED'",
        {"src": SAP_WEBHOOK_SLUG},
    )

    bad_body = json.dumps({"poison_chaos_key": f"bad-{ts}"}).encode("utf-8")
    good_acct = f"ACC-CHAOS-K1-{ts}"
    good_body = json.dumps(
        {
            "account_number": good_acct,
            "external_id": f"SAP-CHAOS-K1-{ts}",
            "full_name": "Chaos K1 Survivor",
            "status": "ACTIVE",
        }
    ).encode("utf-8")

    r_bad = await cell.http.post(
        f"{api}/api/v1/ingress/{SAP_WEBHOOK_SLUG}",
        content=bad_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": cell.sign_hmac(
                secret=secret, timestamp_unix=ts, body=bad_body
            ),
            "X-Idempotency-Key": f"chaos-k1-bad-{ts}",
        },
    )
    r_good = await cell.http.post(
        f"{api}/api/v1/ingress/{SAP_WEBHOOK_SLUG}",
        content=good_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": cell.sign_hmac(
                secret=secret, timestamp_unix=ts, body=good_body
            ),
            "X-Idempotency-Key": f"chaos-k1-good-{ts}",
        },
    )

    good_persisted = 0
    quar_delta = 0
    for _ in range(30):
        good_persisted = await cell.fetch_scalar_int(
            "SELECT count(*) FROM consumers WHERE account_number = :acct",
            {"acct": good_acct},
        )
        quar_now = await cell.fetch_scalar_int(
            "SELECT count(*) FROM raw_event_audit "
            "WHERE source_system = :src AND status = 'QUARANTINED'",
            {"src": SAP_WEBHOOK_SLUG},
        )
        quar_delta = quar_now - quar_before
        if good_persisted >= 1 and quar_delta >= 1:
            break
        await asyncio.sleep(0.25)

    bench_report = await OutageBurstBenchmarkRunner(
        OutageBurstConfig.for_preset(OutageBurstPreset.CI_FAST)
    ).run()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        r_bad.status_code == 202
        and r_good.status_code == 202
        and good_persisted == 1
        and quar_delta >= 1
        and bench_report.crash_recovery_verified
        and bench_report.ami_zero_loss_verified
    )
    return SlaCheckResult(
        check_id="CHAOS-K1",
        name="K-*/A-* Poison-Pill Quarantine & Crash-Before-Commit Idempotency",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed and elapsed_ms <= 20_000.0,
        actual_ms=elapsed_ms,
        sla_ms=20_000.0,
        summary=(
            f"poison_202={r_bad.status_code}, quarantined_delta={quar_delta}, "
            f"survivor_persisted={good_persisted}, "
            f"crash_recovery={bench_report.crash_recovery_verified}"
        ),
        metrics={
            "poison_http": r_bad.status_code,
            "quarantined_delta": quar_delta,
            "survivor_persisted": good_persisted,
            "crash_recovery_verified": bench_report.crash_recovery_verified,
        },
    )


async def check_t1_oms_egress_degraded(cell: LiveCellClient) -> SlaCheckResult:
    """T-*/E-*: Set OMS DEGRADED, publish live outage, verify zero-duplicate recovery."""
    t0 = time.perf_counter()
    gt = cell.config.gridtwin_base_url
    gt_headers = _gridtwin_headers(cell)
    comp_id = await _find_gridtwin_component_id(cell, kind="OMS") or "oms_core"
    stats_before = (await cell.http.get(f"{gt}/oms/core/twin/stats")).json()
    dups_before = int(stats_before.get("duplicate_attempts", 0))

    degraded_http = 0
    restored_http = 0
    reconcile_ok = False
    ts = int(time.time())
    try:
        r_deg = await cell.http.patch(
            f"{gt}/twin/components/{comp_id}",
            headers=gt_headers,
            json={"health_profile": "DEGRADED"},
        )
        degraded_http = r_deg.status_code
        outage_payload = json.dumps(
            {
                "external_outage_id": f"chaos-t1-outage-{ts}",
                "meter_serial": "LG-4200001",
                "hes_vendor": "landis_gyr",
                "detected_at_utc": utc_now().isoformat(),
                "event_category": "OUTAGE",
                "event_type_code": "POWER_LOSS",
                "severity": "FEEDER",
                "feeder_id": "FDR-CHAOS-T1",
            }
        ).encode("utf-8")
        await cell.publish_kafka(
            topic=OUTAGE_STREAM_TOPIC,
            partition_key="LG-4200001",
            payload_bytes=outage_payload,
            event_type="energy.outage.detected",
        )
        rec = await cell.http.get(f"{gt}/twin/reconcile")
        reconcile_ok = rec.status_code == 200
    finally:
        r_ok = await cell.http.patch(
            f"{gt}/twin/components/{comp_id}",
            headers=gt_headers,
            json={"health_profile": "HEALTHY"},
        )
        restored_http = r_ok.status_code

    stats_after = (await cell.http.get(f"{gt}/oms/core/twin/stats")).json()
    dups_delta = int(stats_after.get("duplicate_attempts", 0)) - dups_before
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = degraded_http == 200 and reconcile_ok and restored_http == 200 and dups_delta == 0
    return SlaCheckResult(
        check_id="CHAOS-T1",
        name="T-*/E-* OMS Egress DEGRADED -> Live Outage & Zero-Dup Recovery",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed and elapsed_ms <= 5_000.0,
        actual_ms=elapsed_ms,
        sla_ms=5_000.0,
        summary=(
            f"comp={comp_id}, degraded={degraded_http}, reconcile_ok={reconcile_ok}, "
            f"dups_delta={dups_delta}, restored={restored_http}"
        ),
        metrics={
            "component_id": comp_id,
            "degraded_http": degraded_http,
            "reconcile_ok": reconcile_ok,
            "duplicate_attempts_delta": dups_delta,
            "restored_http": restored_http,
        },
    )


async def check_o1_concurrent_idempotency_contention(cell: LiveCellClient) -> SlaCheckResult:
    """O-*: Fire 10 simultaneous identical bulk-replay calls; prove single replay_id & zero 500s."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    idem_key = f"chaos-o1-idem-{int(time.time())}"
    body = {
        "target_stage": "QUARANTINE",
        "source_system": SAP_WEBHOOK_SLUG,
        "reason": "Chaos O1 concurrent idempotency contention test",
        "idempotency_key": idem_key,
        "max_records": 2,
        "rate_limit_per_sec": 50,
    }

    async def _fire() -> tuple[int, str]:
        resp = await cell.http.post(
            f"{api}/api/v1/replay/bulk/execute", headers=admin_hdr, json=body
        )
        replay_id = str(resp.json().get("replay_id", "")) if resp.status_code == 202 else ""
        return resp.status_code, replay_id

    results = await asyncio.gather(*(_fire() for _ in range(10)))
    statuses = [s for s, _ in results]
    replay_ids = {r for _, r in results if r}
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = all(s == 202 for s in statuses) and len(replay_ids) == 1 and elapsed_ms <= 5_000.0
    return SlaCheckResult(
        check_id="CHAOS-O1",
        name="O-* Concurrent Idempotency Storm (10x Parallel Replay Execute)",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=5_000.0,
        summary=f"202={statuses.count(202)}/10, unique_replay_ids={len(replay_ids)}",
        metrics={"http_202": statuses.count(202), "unique_replay_ids": len(replay_ids)},
    )
