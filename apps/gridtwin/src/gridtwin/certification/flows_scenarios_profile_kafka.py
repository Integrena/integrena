"""Live E2E & Support Observability certification for Profile Read Kafka Step 2 (SCEN-07)."""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import datetime

from gridtwin.certification._profile_kafka_probes import (
    _KAFKA_CALLBACK_TOPIC,
    _PROFILE_SPECS,
    _KafkaProfileProbeOutcome,
    _probe_single_kafka_profile,
)
from gridtwin.certification.client import LiveCellClient, OperatorRole
from gridtwin.certification.exhaustive_bootstrap import ensure_zonos_bound_meter
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.scenario_bootstrap import gridtwin_admin_headers
from seedwork import utc_now


async def _fetch_profile_catalog_state(
    cell: LiveCellClient, *, hdr: dict[str, str]
) -> tuple[dict[str, int], dict[str, tuple[int, str | None]]]:
    resp = await cell.http.get(f"{cell.config.api_base_url}/api/v1/workflows/catalog", headers=hdr)
    resp.raise_for_status()
    waiting_by_type: dict[str, int] = {}
    kafka_state: dict[str, tuple[int, str | None]] = {}
    for item in resp.json().get("items", []):
        wf_type = str(item.get("workflow_type", ""))
        if not wf_type:
            continue
        waiting_by_type[wf_type] = int(item.get("waiting_links_count") or 0)
        if wf_type.endswith("ProfileKafkaStream"):
            kafka_state[wf_type] = (
                int(item.get("step_order") or 0),
                str(item["latest_run_status"]) if item.get("latest_run_status") else None,
            )
    return waiting_by_type, kafka_state


async def check_scen7_profile_read_kafka_observability(
    cell: LiveCellClient,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> SlaCheckResult:
    """Certify all 8 Profile Read use cases over Kafka DIRECT_INGEST + Support Observability + Replay."""
    t0, now = time.perf_counter(), clock()
    ts = int(now.timestamp())
    gt = cell.config.gridtwin_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)
    gt_hdr = gridtwin_admin_headers(cell)
    device_id = await ensure_zonos_bound_meter(cell)
    waiting_before, _ = await _fetch_profile_catalog_state(cell, hdr=admin_hdr)

    cfg_resp = await cell.http.put(
        f"{gt}/hes/zonos/twin/async-profile-config",
        headers=gt_hdr,
        json={
            "mode": "NORMAL",
            "transport": "KAFKA_INTEGRENA",
            "kafka_bootstrap_servers": cell.config.kafka_bootstrap_servers,
            "kafka_topic": _KAFKA_CALLBACK_TOPIC,
            "delay_seconds": 0.15,
        },
    )
    cfg_resp.raise_for_status()

    outcomes: list[_KafkaProfileProbeOutcome] = []
    try:
        for idx, (prof, dest, wf_type) in enumerate(_PROFILE_SPECS):
            outcomes.append(
                await _probe_single_kafka_profile(
                    cell,
                    profile_name=prof,
                    command_to=dest,
                    workflow_type=wf_type,
                    req_id=f"CERT-SCEN7-{idx}-{ts}",
                    device_id=device_id,
                    now=now,
                    admin_hdr=admin_hdr,
                    op_hdr=op_hdr,
                    run_full_obs_checks=True,
                )
            )
    finally:
        await cell.http.put(
            f"{gt}/hes/zonos/twin/async-profile-config",
            headers=gt_hdr,
            json={"mode": "SYNC", "transport": "WEBHOOK"},
        )

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    waiting_after, kafka_catalog = await _fetch_profile_catalog_state(cell, hdr=admin_hdr)
    zero_leaked_waiting = all(
        waiting_after.get(wf, 0) <= waiting_before.get(wf, 0)
        for wf in waiting_after
        if "ProfileReadWorkflow" in wf
    )
    catalog_step2_ok = all(
        kafka_catalog.get(wf_type) == (2, "COMPLETED") for _, _, wf_type in _PROFILE_SPECS
    )
    all_8_completed = all(o.batch_completed for o in outcomes)
    all_8_hot = all(o.hydrated_ok for o in outcomes)
    all_8_cold = all(o.cold_archived_ok for o in outcomes)
    all_8_runs = all(o.runs_list_ok for o in outcomes)
    all_8_replay = all(o.replay_ok for o in outcomes)
    max_search_ms = max((o.search_ms for o in outcomes), default=0.0)
    passed = (
        all_8_completed
        and all_8_hot
        and all_8_cold
        and all_8_runs
        and all_8_replay
        and zero_leaked_waiting
        and catalog_step2_ok
        and elapsed_ms <= 120_000.0
    )
    return SlaCheckResult(
        check_id="SCEN-07",
        name="Profile Read Kafka Step 2 (All 8 Use Cases Individually: E2E + Hot/Cold Obs + Replay)",
        category=FlowCategory.ALL_SCENARIOS,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=120_000.0,
        summary=(
            f"completed={sum(1 for o in outcomes if o.batch_completed)}/8, "
            f"hot_obs={sum(1 for o in outcomes if o.hydrated_ok)}/8, "
            f"cold_igb={sum(1 for o in outcomes if o.cold_archived_ok)}/8, "
            f"runs_idx={sum(1 for o in outcomes if o.runs_list_ok)}/8, "
            f"replay={sum(1 for o in outcomes if o.replay_ok)}/8, "
            f"zero_leaked_waiting={zero_leaked_waiting}, catalog_step2={catalog_step2_ok}, "
            f"max_search_ms={max_search_ms:.1f}"
        ),
        metrics={
            "completed_count": sum(1 for o in outcomes if o.batch_completed),
            "hot_obs_count": sum(1 for o in outcomes if o.hydrated_ok),
            "cold_igb_count": sum(1 for o in outcomes if o.cold_archived_ok),
            "runs_list_count": sum(1 for o in outcomes if o.runs_list_ok),
            "replay_count": sum(1 for o in outcomes if o.replay_ok),
            "zero_leaked_waiting": zero_leaked_waiting,
            "catalog_step2_ok": catalog_step2_ok,
            "max_search_ms": round(max_search_ms, 2),
        },
    )


__all__ = ["check_scen7_profile_read_kafka_observability"]
