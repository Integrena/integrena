"""Live E2E certification checks for Security/Negative Matrix, Flow #1 Sync, and Flow #2 Webhooks."""

from __future__ import annotations

import asyncio
import json
import time
import urllib.parse

from gridtwin.certification.client import (
    SAP_CONNECTION_SLUG,
    SAP_WEBHOOK_SECRET_REF,
    SAP_WEBHOOK_SLUG,
    LiveCellClient,
    OperatorRole,
)
from gridtwin.certification.exhaustive_bootstrap import (
    ensure_scheduled_entity,
    trigger_and_wait_scheduled_sync,
)
from gridtwin.certification.models import FlowCategory, SlaCheckResult


async def check_security_negative_matrix(cell: LiveCellClient) -> SlaCheckResult:
    """Verify 401/403/422 perimeter AuthN, 4-Layer RBAC, bad HMAC, and inverted replay rejection."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    viewer_hdr = await cell.auth_headers(OperatorRole.VIEWER)
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)

    unauth = (await cell.http.get(f"{api}/api/v1/workflows/catalog")).status_code
    viewer_audit = (await cell.http.get(f"{api}/api/v1/audit-log", headers=viewer_hdr)).status_code
    admin_audit = (await cell.http.get(f"{api}/api/v1/audit-log", headers=admin_hdr)).status_code
    op_bulk_exec = (
        await cell.http.post(
            f"{api}/api/v1/replay/bulk/execute",
            headers=op_hdr,
            json={
                "target_stage": "QUARANTINE",
                "reason": "RBAC negative probe by operator",
                "idempotency_key": f"cert-rbac-{int(time.time())}",
                "limit": 1,
            },
        )
    ).status_code
    bad_hmac = (
        await cell.http.post(
            f"{api}/api/v1/ingress/{SAP_WEBHOOK_SLUG}",
            content=b'{"account_number":"TAMPERED"}',
            headers={
                "Content-Type": "application/json",
                "X-Integrena-Timestamp": str(int(time.time())),
                "X-Integrena-Signature": "sha256=" + ("0" * 64),
            },
        )
    ).status_code
    inverted_window = (
        await cell.http.post(
            f"{api}/api/v1/replay/bulk/preview",
            headers=admin_hdr,
            json={
                "target_stage": "QUARANTINE",
                "from_utc": "2026-12-30T00:00:00Z",
                "to_utc": "2026-12-29T00:00:00Z",
                "limit": 10,
            },
        )
    ).status_code
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        unauth == 401
        and viewer_audit == 403
        and admin_audit == 200
        and op_bulk_exec == 403
        and bad_hmac == 401
        and inverted_window == 422
    )
    return SlaCheckResult(
        check_id="SEC-01",
        name="AuthN, 4-Layer RBAC, HMAC & Negative Guardrails",
        category=FlowCategory.SECURITY_NEGATIVE,
        passed=passed and elapsed_ms <= 5_000.0,
        actual_ms=elapsed_ms,
        sla_ms=5_000.0,
        summary=(
            f"unauth={unauth}, viewer_audit={viewer_audit}, admin_audit={admin_audit}, "
            f"op_bulk_exec={op_bulk_exec}, bad_hmac={bad_hmac}, bad_window={inverted_window}"
        ),
        metrics={
            "unauth": unauth,
            "viewer_audit": viewer_audit,
            "admin_audit": admin_audit,
            "op_bulk": op_bulk_exec,
            "bad_hmac": bad_hmac,
            "bad_window": inverted_window,
        },
    )


async def check_flow1_master_sync(cell: LiveCellClient) -> SlaCheckResult:
    """Trigger live ConnectionEntitySyncWorkflow, poll to COMPLETED, and check FK reconciliation."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    hdr = await cell.auth_headers(OperatorRole.ADMIN)

    conns_resp = await cell.http.get(f"{api}/api/v1/connections", headers=hdr)
    conns_resp.raise_for_status()
    items = conns_resp.json()["items"]
    sap_entry = next(
        (c for c in items if c["connection"]["slug"] == SAP_CONNECTION_SLUG),
        None,
    )
    if sap_entry is None:
        return SlaCheckResult(
            check_id="FLOW-01",
            name="Flow #1 Master Sync Workflow & FK Integrity",
            category=FlowCategory.SYNC_BATCH,
            passed=False,
            actual_ms=(time.perf_counter() - t0) * 1000.0,
            sla_ms=30_000.0,
            summary="Connection 'gridtwin-sap-isu' not found in live cell.",
        )

    conn_id = str(sap_entry["connection"]["id"])
    detail_resp = await cell.http.get(f"{api}/api/v1/connections/{conn_id}", headers=hdr)
    detail_resp.raise_for_status()
    entities = detail_resp.json().get("entities", [])
    enabled = [e for e in entities if e.get("is_enabled")]
    target_ent = next(
        (e for e in enabled if e.get("source_entity_name") == "ServiceOrders"), None
    ) or next((e for e in enabled if e.get("sync_mode") != "WEBHOOK"), None)
    if target_ent is None:
        return SlaCheckResult(
            check_id="FLOW-01",
            name="Flow #1 Scheduled Master Sync & FK Integrity",
            category=FlowCategory.SYNC_BATCH,
            passed=False,
            actual_ms=(time.perf_counter() - t0) * 1000.0,
            sla_ms=30_000.0,
            summary="No enabled entity found on gridtwin-sap-isu.",
        )

    ent_id = str(target_ent["id"])
    schedule_id = await ensure_scheduled_entity(
        cell, conn_id=conn_id, entities=entities, target_ent=target_ent, hdr=hdr
    )
    gt_token = cell.config.gridtwin_admin_token.strip()
    gt_hdr = {"Authorization": f"Bearer {gt_token}"} if gt_token else {}
    await cell.http.post(
        f"{cell.config.gridtwin_base_url}/twin/components/cis_sap_isu/tick",
        headers=gt_hdr,
    )
    (
        trig_status,
        wf_status,
        trigger_type,
        records_synced,
        wf_id,
    ) = await trigger_and_wait_scheduled_sync(
        cell, ent_id=ent_id, schedule_id=schedule_id or "", hdr=hdr
    )

    detail_trigger_label, stages_shape, summary_headline = "", "", ""
    if wf_id:
        enc_wf = "/".join(urllib.parse.quote(seg, safe="") for seg in wf_id.split("/"))
        wf_det = await cell.http.get(f"{api}/api/v1/workflows/{enc_wf}", headers=hdr)
        if wf_det.status_code == 200:
            body = wf_det.json()
            detail_trigger_label = str(body.get("summary", {}).get("trigger_label", ""))
            ps = body.get("pipeline_summary") or {}
            stages_shape = str(ps.get("stages_shape", ""))
            summary_headline = str(ps.get("headline", ""))

    # Reconciliation: check FK integrity on service_points -> premises by business premise_code
    orphan_sp = await cell.fetch_scalar_int(
        "SELECT count(*) FROM service_points sp "
        "LEFT JOIN premises p ON p.premise_code = sp.premise_code "
        "WHERE sp.premise_code IS NOT NULL AND p.premise_code IS NULL"
    )
    catalog_t0 = time.perf_counter()
    cat_resp = await cell.http.get(f"{api}/api/v1/workflows/catalog", headers=hdr)
    catalog_ms = (time.perf_counter() - catalog_t0) * 1000.0
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = (
        trig_status == 202
        and wf_status == "COMPLETED"
        and trigger_type == "SCHEDULED"
        and detail_trigger_label == "Scheduled"
        and stages_shape == "INBOUND_PROCESS"
        and bool(summary_headline)
        and orphan_sp == 0
        and cat_resp.status_code == 200
        and elapsed_ms <= 30_000.0
    )
    return SlaCheckResult(
        check_id="FLOW-01",
        name="Flow #1 Scheduled Master Sync & FK Integrity",
        category=FlowCategory.SYNC_BATCH,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=30_000.0,
        summary=(
            f"entity={target_ent['source_entity_name']}, trigger={trigger_type}/{detail_trigger_label}, "
            f"shape={stages_shape}, status={wf_status}, synced={records_synced}, "
            f"fk_orphans={orphan_sp}, catalog_read={catalog_ms:.1f}ms"
        ),
        metrics={
            "trigger_http": trig_status,
            "trigger_type": trigger_type,
            "stages_shape": stages_shape,
            "sync_status": wf_status,
            "records_synced": records_synced,
            "fk_orphans": orphan_sp,
            "catalog_read_ms": round(catalog_ms, 2),
        },
    )


_NON_SCHEDULED_SYNC_WF_SQL = (
    "SELECT count(*) FROM workflow_executions_index "
    "WHERE workflow_type = 'platform.ConnectionEntitySyncWorkflow' "
    "AND workflow_id NOT LIKE 'sync:%-20%Z'"
)


async def check_flow2_realtime_webhook(
    cell: LiveCellClient, *, batch_size: int = 25
) -> SlaCheckResult:
    """Send signed valid + duplicate + malformed DATA webhooks and verify Kafka->PG reconciliation."""
    t0 = time.perf_counter()
    api = cell.config.api_base_url
    secret = cell.read_secret(SAP_WEBHOOK_SECRET_REF)
    run_id = int(time.time())
    ts_int = run_id

    wf_before = await cell.fetch_scalar_int(_NON_SCHEDULED_SYNC_WF_SQL)
    quar_before = await cell.fetch_scalar_int(
        "SELECT count(*) FROM raw_event_audit "
        "WHERE source_system = :src AND status = 'QUARANTINED'",
        {"src": SAP_WEBHOOK_SLUG},
    )

    unique_count = max(5, batch_size - 5)
    dup_count = 3
    malformed_count = 2
    statuses: list[int] = []

    async def _post_one(payload_obj: dict[str, object], idk: str) -> None:
        raw = json.dumps(payload_obj).encode("utf-8")
        sig = cell.sign_hmac(secret=secret, timestamp_unix=ts_int, body=raw)
        resp = await cell.http.post(
            f"{api}/api/v1/ingress/{SAP_WEBHOOK_SLUG}",
            content=raw,
            headers={
                "Content-Type": "application/json",
                "X-Integrena-Timestamp": str(ts_int),
                "X-Integrena-Signature": sig,
                "X-Idempotency-Key": idk,
            },
        )
        statuses.append(resp.status_code)

    coros = [
        *(
            _post_one(
                {
                    "account_number": f"ACC-CERT-{run_id}-{idx:04d}",
                    "external_id": f"SAP-CERT-{run_id}-{idx:04d}",
                    "full_name": f"Cert Consumer {idx}",
                    "status": "ACTIVE",
                },
                f"cert-{run_id}-u-{idx}",
            )
            for idx in range(unique_count)
        ),
        *(
            _post_one(
                {
                    "account_number": f"ACC-CERT-{run_id}-0000",
                    "external_id": f"SAP-CERT-{run_id}-0000",
                    "full_name": f"Cert Consumer Coalesced {idx}",
                    "status": "ACTIVE",
                },
                f"cert-{run_id}-d-{idx}",
            )
            for idx in range(dup_count)
        ),
        *(
            _post_one({"corrupt_cert_payload": f"bad-{run_id}-{idx}"}, f"cert-{run_id}-m-{idx}")
            for idx in range(malformed_count)
        ),
    ]

    t_ing = time.perf_counter()
    await asyncio.gather(*coros)
    ingress_ms = (time.perf_counter() - t_ing) * 1000.0

    persisted = 0
    quar_delta = 0
    for _ in range(40):
        persisted = await cell.fetch_scalar_int(
            "SELECT count(*) FROM consumers WHERE account_number LIKE :pat",
            {"pat": f"ACC-CERT-{run_id}-%"},
        )
        quar_now = await cell.fetch_scalar_int(
            "SELECT count(*) FROM raw_event_audit "
            "WHERE source_system = :src AND status = 'QUARANTINED'",
            {"src": SAP_WEBHOOK_SLUG},
        )
        quar_delta = quar_now - quar_before
        if persisted >= unique_count and quar_delta >= malformed_count:
            break
        await asyncio.sleep(0.25)

    wf_after = await cell.fetch_scalar_int(_NON_SCHEDULED_SYNC_WF_SQL)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    total_sent = unique_count + dup_count + malformed_count
    temporal_spawned = wf_after - wf_before
    passed = (
        len(statuses) == total_sent
        and all(s == 202 for s in statuses)
        and persisted == unique_count
        and quar_delta >= malformed_count
        and temporal_spawned == 0
        and elapsed_ms <= 15_000.0
    )
    return SlaCheckResult(
        check_id="FLOW-02",
        name="Flow #2 Kafka-First DATA Webhooks & Conservation",
        category=FlowCategory.WEBHOOK_REALTIME,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=15_000.0,
        summary=(
            f"202={statuses.count(202)}/{total_sent}, persisted={persisted}/{unique_count}, "
            f"quarantined={quar_delta}, temporal_runs={temporal_spawned}, ingress={ingress_ms:.1f}ms"
        ),
        metrics={
            "total_sent": total_sent,
            "http_202": statuses.count(202),
            "unique_persisted": persisted,
            "quarantined_delta": quar_delta,
            "temporal_runs_spawned": temporal_spawned,
            "ingress_ms": round(ingress_ms, 2),
        },
    )
