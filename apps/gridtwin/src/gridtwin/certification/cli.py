"""Unified CLI entrypoint for the GridTwin All-6-Flow Live E2E & SLA Certification Suite."""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from pathlib import Path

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
from gridtwin.certification.models import (
    CertificationProfile,
    CertificationReport,
    SlaCheckResult,
)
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
            CertificationProfile.EXHAUSTIVE.value,
        ],
        default=CertificationProfile.FULL.value,
        help="Certification profile depth (smoke, full, or exhaustive 21/21).",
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


async def run_live_certification(
    *,
    profile: CertificationProfile,
    config: CertificationConfig | None = None,
) -> CertificationReport:
    started = utc_now()
    resolved_cfg = config or CertificationConfig.from_env()
    checks: list[SlaCheckResult] = []

    async with LiveCellClient(resolved_cfg) as cell:
        checks.append(await check_security_negative_matrix(cell))
        checks.append(await check_flow1_master_sync(cell))
        checks.append(
            await check_flow2_realtime_webhook(
                cell,
                batch_size=15 if profile is CertificationProfile.SMOKE else 40,
            )
        )
        checks.append(await check_flow3_command_and_profile_read(cell))
        checks.append(
            await check_flow4_realtime_outage_stream(
                cell,
                event_count=5 if profile is CertificationProfile.SMOKE else 10,
            )
        )
        if profile in {CertificationProfile.FULL, CertificationProfile.EXHAUSTIVE}:
            checks.append(await check_flow5_bulk_ami_and_storm_bulkhead(cell))
        checks.append(await check_flow6_universal_replay_and_lineage(cell))
        if profile is CertificationProfile.EXHAUSTIVE:
            checks.append(await check_exhaustive_all_8_profile_reads(cell))
            checks.append(await check_exhaustive_notification_workflows(cell))
            checks.append(await check_exhaustive_remaining_energy_workflows(cell))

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
