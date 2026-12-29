"""7-Category Break-Every-Tool Chaos & Resilience Certification CLI (Toxiproxy + GridTwin)."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

from gridtwin.certification.chaos_app_probes import (
    check_k1_kafka_poison_and_crash_recovery,
    check_o1_concurrent_idempotency_contention,
    check_r1_gridtwin_external_fault,
    check_t1_oms_egress_degraded,
)
from gridtwin.certification.chaos_infra_probes import (
    check_g1_graceful_drain_and_rss_headroom,
    check_p1_postgres_toxiproxy_fault,
    check_s1_s3_toxiproxy_fault,
)
from gridtwin.certification.client import CertificationConfig, LiveCellClient
from gridtwin.certification.models import CertificationProfile, CertificationReport
from gridtwin.certification.toxiproxy_client import (
    DEFAULT_TOXIPROXY_URL,
    ToxiproxyClient,
    load_proxy_specs,
)
from seedwork import utc_now

_REPO_ROOT = Path(__file__).resolve().parents[5]
_PROXIES_CONFIG = _REPO_ROOT / "apps" / "gridtwin" / "chaos" / "toxiproxy" / "proxies.json"


async def run_chaos_certification(
    *,
    config: CertificationConfig | None = None,
) -> CertificationReport:
    """Run all 7 Break-Every-Tool chaos categories against the live cell."""
    started = utc_now()
    cfg = config or CertificationConfig.from_env()
    toxi_url = os.environ.get("INTEGRENA_TOXIPROXY_URL", DEFAULT_TOXIPROXY_URL)
    async with LiveCellClient(cfg) as cell:
        toxi = ToxiproxyClient(cell.http, base_url=toxi_url)
        toxiproxy_up = await toxi.is_reachable()
        if toxiproxy_up:
            for spec in load_proxy_specs(_PROXIES_CONFIG):
                await toxi.ensure_proxy(spec)
        try:
            checks = (
                await check_r1_gridtwin_external_fault(cell),
                await check_k1_kafka_poison_and_crash_recovery(cell),
                await check_p1_postgres_toxiproxy_fault(cell, toxi, toxiproxy_up=toxiproxy_up),
                await check_s1_s3_toxiproxy_fault(toxi, toxiproxy_up=toxiproxy_up),
                await check_t1_oms_egress_degraded(cell),
                await check_o1_concurrent_idempotency_contention(cell),
                await check_g1_graceful_drain_and_rss_headroom(cell),
            )
        finally:
            if toxiproxy_up:
                await toxi.reset_all()
    return CertificationReport(
        profile=CertificationProfile.CHAOS,
        started_at_utc=started,
        finished_at_utc=utc_now(),
        checks=checks,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Integrena 7-Category Break-Every-Tool Chaos CLI")
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument("--output-md", type=Path, default=None)
    args = parser.parse_args(argv)
    report = asyncio.run(run_chaos_certification())
    markdown = report.write_outputs(output_json=args.output_json, output_md=args.output_md)
    sys.stdout.write(markdown)
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
