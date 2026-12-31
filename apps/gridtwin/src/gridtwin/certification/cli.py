"""Unified CLI entrypoint for the GridTwin All-6-Flow Live E2E & SLA Certification Suite."""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path

import httpx
from temporalio.exceptions import TemporalError

from gridtwin.certification.client import CertificationConfig, LiveCellClient
from gridtwin.certification.flows_energy import (
    check_flow3_command_and_profile_read,
    check_flow4_realtime_outage_stream,
    check_flow5_bulk_ami_and_storm_bulkhead,
    check_flow6_universal_replay_and_lineage,
)
from gridtwin.certification.flows_exhaustive import (
    check_exhaustive_all_8_profile_reads,
    check_exhaustive_notification_workflows,
    check_exhaustive_remaining_energy_workflows,
)
from gridtwin.certification.flows_platform import (
    check_flow1_master_sync,
    check_flow2_realtime_webhook,
    check_security_negative_matrix,
)
from gridtwin.certification.flows_scenarios_commands import (
    check_scen3_remote_disconnect_ingress_and_rules,
    check_scen4_oracle_mdm_and_extract_matrix,
)
from gridtwin.certification.flows_scenarios_connected import (
    check_scen6_connected_async_workflows,
)
from gridtwin.certification.flows_scenarios_onboarding import (
    check_scen5_capability_driven_onboarding,
)
from gridtwin.certification.flows_scenarios_profile_kafka import (
    check_scen7_profile_read_kafka_observability,
)
from gridtwin.certification.flows_scenarios_sync import (
    check_scen1_living_master_data_matrix,
    check_scen2_outbound_erp_sync_matrix,
)
from gridtwin.certification.models import (
    CertificationProfile,
    CertificationReport,
    FlowCategory,
    SlaCheckResult,
)
from security import scrub_string_value
from seedwork import utc_now


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="integrena-certify",
        description="Run live All-6-Flow E2E, Reconciliation, and SLA Certification against Integrena.",
    )
    parser.add_argument(
        "--profile",
        choices=[
            CertificationProfile.SMOKE.value,
            CertificationProfile.FULL.value,
            CertificationProfile.SCENARIOS.value,
            CertificationProfile.EXHAUSTIVE.value,
        ],
        default=CertificationProfile.FULL.value,
        help="Certification profile depth (smoke, full, scenarios, or exhaustive 21/21 + scenarios).",
    )
    parser.add_argument(
        "--output-json",
        type=Path,
        default=None,
        help="Optional path to write machine-readable JSON certification report.",
    )
    parser.add_argument(
        "--output-md",
        type=Path,
        default=None,
        help="Optional path to write Markdown release-readiness scorecard.",
    )
    return parser.parse_args(argv)


_RECOVERABLE_CHECK_ERRORS = (
    TimeoutError,
    OSError,
    RuntimeError,
    ValueError,
    KeyError,
    httpx.HTTPError,
    TemporalError,
)


async def run_check_safe(
    *,
    check_id: str,
    name: str,
    category: FlowCategory,
    sla_ms: float,
    runner: Callable[[], Awaitable[SlaCheckResult]],
) -> SlaCheckResult:
    """Execute one certification check behind a typed error boundary (never raw traceback)."""
    t0 = time.perf_counter()
    try:
        return await runner()
    except _RECOVERABLE_CHECK_ERRORS as exc:
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        detail = scrub_string_value(f"{type(exc).__name__}: {exc}")[:240]
        return SlaCheckResult(
            check_id=check_id,
            name=name,
            category=category,
            passed=False,
            actual_ms=elapsed_ms,
            sla_ms=sla_ms,
            summary=f"EXECUTION_ERROR: {detail}",
            metrics={"error_type": type(exc).__name__},
        )


type _CheckSpec = tuple[str, str, FlowCategory, float, Callable[[], Awaitable[SlaCheckResult]]]


def _build_scenario_check_specs(cell: LiveCellClient) -> list[_CheckSpec]:
    """Return the single-source list of all-scenario certification checks."""
    return [
        (
            "SCEN-01",
            "Living Multi-Entity Sync Matrix (Delta, No-Data, Dirty, 503)",
            FlowCategory.ALL_SCENARIOS,
            60_000.0,
            lambda: check_scen1_living_master_data_matrix(cell),
        ),
        (
            "SCEN-02",
            "Outbound ERP Sync Matrix (Delivered -> Up-To-Date Skip)",
            FlowCategory.ALL_SCENARIOS,
            30_000.0,
            lambda: check_scen2_outbound_erp_sync_matrix(cell),
        ),
        (
            "SCEN-03",
            "Remote Disconnect via Real Signed Ingress & Policy Rules",
            FlowCategory.ALL_SCENARIOS,
            30_000.0,
            lambda: check_scen3_remote_disconnect_ingress_and_rules(cell),
        ),
        (
            "SCEN-04",
            "Oracle MDM Health, Live HES->MDM Delivery & Negative ProfileRead",
            FlowCategory.ALL_SCENARIOS,
            35_000.0,
            lambda: check_scen4_oracle_mdm_and_extract_matrix(cell),
        ),
        (
            "SCEN-05",
            "Capability-Driven Onboarding Matrix (Live, Curated, Webhook, Topics, Paths)",
            FlowCategory.ALL_SCENARIOS,
            30_000.0,
            lambda: check_scen5_capability_driven_onboarding(cell),
        ),
        (
            "SCEN-06",
            "Connected Async Workflows (202 ACK -> Signed Webhook -> Run Tree & Lineage)",
            FlowCategory.ALL_SCENARIOS,
            30_000.0,
            lambda: check_scen6_connected_async_workflows(cell),
        ),
        (
            "SCEN-07",
            "Profile Read Kafka Step 2 (All 8 Use Cases + Hot/Cold Support Obs + 1-Click Replay)",
            FlowCategory.ALL_SCENARIOS,
            60_000.0,
            lambda: check_scen7_profile_read_kafka_observability(cell),
        ),
    ]


async def run_live_certification(
    *,
    profile: CertificationProfile,
    config: CertificationConfig | None = None,
) -> CertificationReport:
    started = utc_now()
    resolved_cfg = config or CertificationConfig.from_env()
    checks: list[SlaCheckResult] = []

    async with LiveCellClient(resolved_cfg) as cell:
        if profile is CertificationProfile.SCENARIOS:
            specs: list[_CheckSpec] = _build_scenario_check_specs(cell)
        else:
            batch_sz = 15 if profile is CertificationProfile.SMOKE else 40
            evt_cnt = 5 if profile is CertificationProfile.SMOKE else 10
            specs = [
                (
                    "SEC-01",
                    "AuthN, 4-Layer RBAC, HMAC & Negative Guardrails",
                    FlowCategory.SECURITY_NEGATIVE,
                    5_000.0,
                    lambda: check_security_negative_matrix(cell),
                ),
                (
                    "FLOW-01",
                    "Flow #1 Scheduled Master Sync & FK Integrity",
                    FlowCategory.SYNC_BATCH,
                    30_000.0,
                    lambda: check_flow1_master_sync(cell),
                ),
                (
                    "FLOW-02",
                    "Flow #2 Kafka-First DATA Webhooks & Conservation",
                    FlowCategory.WEBHOOK_REALTIME,
                    15_000.0,
                    lambda: check_flow2_realtime_webhook(cell, batch_size=batch_sz),
                ),
                (
                    "FLOW-03",
                    "Flow #3 Command Callback & Profile Read",
                    FlowCategory.COMMAND_CALLBACK,
                    25_000.0,
                    lambda: check_flow3_command_and_profile_read(cell),
                ),
                (
                    "FLOW-04",
                    "Flow #4 Real-Time Outage Stream",
                    FlowCategory.REALTIME_STREAM,
                    15_000.0,
                    lambda: check_flow4_realtime_outage_stream(cell, event_count=evt_cnt),
                ),
            ]
            if profile in {CertificationProfile.FULL, CertificationProfile.EXHAUSTIVE}:
                specs.append(
                    (
                        "FLOW-05",
                        "Flow #5 Bulk AMI & Storm Bulkhead",
                        FlowCategory.BULK,
                        30_000.0,
                        lambda: check_flow5_bulk_ami_and_storm_bulkhead(cell),
                    )
                )
            specs.append(
                (
                    "FLOW-06",
                    "Flow #6 Universal Replay & Lineage",
                    FlowCategory.REPLAY_LINEAGE,
                    20_000.0,
                    lambda: check_flow6_universal_replay_and_lineage(cell),
                )
            )
            if profile is CertificationProfile.EXHAUSTIVE:
                specs.extend(
                    [
                        (
                            "EXH-01",
                            "Exhaustive All 8 Profile Reads",
                            FlowCategory.EXHAUSTIVE_WORKFLOWS,
                            60_000.0,
                            lambda: check_exhaustive_all_8_profile_reads(cell),
                        ),
                        (
                            "EXH-02",
                            "Exhaustive Notification Workflows",
                            FlowCategory.EXHAUSTIVE_WORKFLOWS,
                            30_000.0,
                            lambda: check_exhaustive_notification_workflows(cell),
                        ),
                        (
                            "EXH-03",
                            "All Remaining 7 Energy Temporal Workflows",
                            FlowCategory.EXHAUSTIVE_WORKFLOWS,
                            45_000.0,
                            lambda: check_exhaustive_remaining_energy_workflows(cell),
                        ),
                        *_build_scenario_check_specs(cell),
                    ]
                )
        for cid, cname, cat, sla, fn in specs:
            checks.append(
                await run_check_safe(check_id=cid, name=cname, category=cat, sla_ms=sla, runner=fn)
            )

    return CertificationReport(
        profile=profile,
        started_at_utc=started,
        finished_at_utc=utc_now(),
        checks=tuple(checks),
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    profile = CertificationProfile(args.profile)
    report = asyncio.run(run_live_certification(profile=profile))
    markdown = report.write_outputs(output_json=args.output_json, output_md=args.output_md)
    sys.stdout.write(markdown)
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
