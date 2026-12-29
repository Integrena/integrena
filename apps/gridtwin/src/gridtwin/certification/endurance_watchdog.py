"""Continuous multi-day (24h-7d+) endurance soak, drift & 99.9% rolling SLA watchdog."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import resource
import signal
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import httpx
import structlog

from gridtwin.certification.chaos_runner import run_chaos_certification
from gridtwin.certification.cli import run_live_certification
from gridtwin.certification.client import CertificationConfig, LiveCellClient
from gridtwin.certification.models import (
    CertificationProfile,
    CertificationReport,
    FlowCategory,
    SlaCheckResult,
)
from seedwork import JsonDict, utc_now

logger = structlog.get_logger(__name__)

MIN_ROLLING_AVAILABILITY_PCT = 99.9
MAX_PEAK_RSS_MB = 2048.0
MAX_RSS_DRIFT_MB = 128.0
MAX_PG_ACTIVE_CONNECTIONS = 100
_DEFAULT_SMOKE_CHECK_COUNT = 6


def _current_rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
    return float(usage) / divisor


@dataclass(frozen=True, slots=True)
class EnduranceCycleSnapshot:
    """Telemetry recorded at the end of one continuous endurance watchdog cycle."""

    cycle_index: int
    recorded_at_utc: datetime
    passed_checks: int
    total_checks: int
    rss_mb: float
    pg_active_connections: int
    fk_orphans: int
    readyz_ok: bool
    chaos_ran: bool
    cycle_ms: float

    def to_json_dict(self) -> JsonDict:
        return {
            "cycle_index": self.cycle_index,
            "recorded_at_utc": self.recorded_at_utc.isoformat(),
            "passed_checks": self.passed_checks,
            "total_checks": self.total_checks,
            "rss_mb": round(self.rss_mb, 2),
            "pg_active_connections": self.pg_active_connections,
            "fk_orphans": self.fk_orphans,
            "readyz_ok": self.readyz_ok,
            "chaos_ran": self.chaos_ran,
            "cycle_ms": round(self.cycle_ms, 2),
        }


def evaluate_endurance_window(
    snapshots: Sequence[EnduranceCycleSnapshot],
    *,
    started_at_utc: datetime,
    finished_at_utc: datetime,
) -> CertificationReport:
    """Evaluate rolling 99.9% availability, RSS leak slope, PG pool stability & zero-orphan SLA."""
    if not snapshots:
        empty = SlaCheckResult(
            check_id="END-01",
            name="Continuous Endurance Rolling Availability (>=99.9%)",
            category=FlowCategory.CONTINUOUS_ENDURANCE,
            passed=False,
            actual_ms=0.0,
            sla_ms=0.0,
            summary="No endurance cycles were completed.",
        )
        return CertificationReport(
            profile=CertificationProfile.ENDURANCE,
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            checks=(empty,),
        )

    total_checks = sum(s.total_checks for s in snapshots)
    passed_checks = sum(s.passed_checks for s in snapshots)
    availability_pct = (passed_checks / total_checks * 100.0) if total_checks > 0 else 0.0
    avg_cycle_ms = sum(s.cycle_ms for s in snapshots) / len(snapshots)

    peak_rss = max(s.rss_mb for s in snapshots)
    split = max(1, len(snapshots) // 2)
    early_rss = sum(s.rss_mb for s in snapshots[:split]) / split
    late_rss = sum(s.rss_mb for s in snapshots[-split:]) / split
    rss_drift_mb = max(0.0, late_rss - early_rss)

    peak_pg_conns = max(s.pg_active_connections for s in snapshots)
    max_orphans = max(s.fk_orphans for s in snapshots)
    all_ready = all(s.readyz_ok for s in snapshots)

    checks = (
        SlaCheckResult(
            check_id="END-01",
            name="Continuous Rolling Availability (>=99.9% SLA)",
            category=FlowCategory.CONTINUOUS_ENDURANCE,
            passed=availability_pct >= MIN_ROLLING_AVAILABILITY_PCT and all_ready,
            actual_ms=avg_cycle_ms,
            sla_ms=60_000.0,
            summary=(
                f"cycles={len(snapshots)}, checks={passed_checks}/{total_checks}, "
                f"availability={availability_pct:.3f}%, readyz_all_ok={all_ready}"
            ),
            metrics={
                "cycles": len(snapshots),
                "passed_checks": passed_checks,
                "total_checks": total_checks,
                "availability_pct": round(availability_pct, 4),
                "readyz_all_ok": all_ready,
            },
        ),
        SlaCheckResult(
            check_id="END-02",
            name="Memory Stability & Zero Leak Slope (<2 GB RSS)",
            category=FlowCategory.CONTINUOUS_ENDURANCE,
            passed=peak_rss < MAX_PEAK_RSS_MB and rss_drift_mb <= MAX_RSS_DRIFT_MB,
            actual_ms=peak_rss,
            sla_ms=MAX_PEAK_RSS_MB,
            unit="MB",
            summary=f"peak_rss={peak_rss:.1f}MB, drift={rss_drift_mb:.1f}MB",
            metrics={
                "peak_rss_mb": round(peak_rss, 2),
                "rss_drift_mb": round(rss_drift_mb, 2),
            },
        ),
        SlaCheckResult(
            check_id="END-03",
            name="PostgreSQL Pool Hygiene & Zero FK Orphan Drift",
            category=FlowCategory.CONTINUOUS_ENDURANCE,
            passed=peak_pg_conns <= MAX_PG_ACTIVE_CONNECTIONS and max_orphans == 0,
            actual_ms=float(peak_pg_conns),
            sla_ms=float(MAX_PG_ACTIVE_CONNECTIONS),
            unit="conns",
            summary=f"peak_pg_conns={peak_pg_conns}, max_fk_orphans={max_orphans}",
            metrics={
                "peak_pg_connections": peak_pg_conns,
                "max_fk_orphans": max_orphans,
            },
        ),
    )
    return CertificationReport(
        profile=CertificationProfile.ENDURANCE,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        checks=checks,
    )


async def _collect_cell_drift_metrics(cfg: CertificationConfig) -> tuple[int, int, bool]:
    async with LiveCellClient(cfg) as cell:
        pg_conns = await cell.fetch_scalar_int(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
        )
        orphans = await cell.fetch_scalar_int(
            "SELECT count(*) FROM service_points sp "
            "LEFT JOIN premises p ON p.premise_code = sp.premise_code "
            "WHERE sp.premise_code IS NOT NULL AND p.premise_code IS NULL"
        )
        ready_resp = await cell.http.get(f"{cell.config.api_base_url}/readyz")
        return pg_conns, orphans, ready_resp.status_code == 200


async def _execute_endurance_cycle(
    *,
    cycle: int,
    cfg: CertificationConfig,
    chaos_every_n: int,
    last_total: int,
) -> EnduranceCycleSnapshot:
    t0 = time.perf_counter()
    chaos_ran = False
    try:
        flow_report = await run_live_certification(profile=CertificationProfile.SMOKE, config=cfg)
        passed = flow_report.passed_count
        total = flow_report.total_count
        if chaos_every_n > 0 and (cycle % chaos_every_n == 0):
            chaos_report = await run_chaos_certification(config=cfg)
            passed += chaos_report.passed_count
            total += chaos_report.total_count
            chaos_ran = True
        pg_conns, orphans, ready_ok = await _collect_cell_drift_metrics(cfg)
    except (httpx.HTTPError, TimeoutError, OSError):
        logger.exception("endurance_cycle_transport_failure", cycle=cycle)
        passed = 0
        total = max(1, last_total)
        pg_conns = 0
        orphans = 0
        ready_ok = False

    return EnduranceCycleSnapshot(
        cycle_index=cycle,
        recorded_at_utc=utc_now(),
        passed_checks=passed,
        total_checks=total,
        rss_mb=_current_rss_mb(),
        pg_active_connections=pg_conns,
        fk_orphans=orphans,
        readyz_ok=ready_ok,
        chaos_ran=chaos_ran,
        cycle_ms=(time.perf_counter() - t0) * 1000.0,
    )


async def run_endurance_watchdog(
    *,
    duration_hours: float = 24.0,
    interval_seconds: float = 300.0,
    max_cycles: int | None = None,
    chaos_every_n: int = 0,
    jsonl_log: Path | None = None,
    config: CertificationConfig | None = None,
) -> CertificationReport:
    """Execute continuous multi-cycle certification until duration, max_cycles, or SIGTERM."""
    started = utc_now()
    cfg = config or CertificationConfig.from_env()
    deadline = time.monotonic() + (duration_hours * 3600.0)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    installed_signals: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)
            installed_signals.append(sig)

    snapshots: list[EnduranceCycleSnapshot] = []
    cycle = 0
    last_total = _DEFAULT_SMOKE_CHECK_COUNT
    try:
        while not stop_event.is_set():
            if max_cycles is not None and cycle >= max_cycles:
                break
            if time.monotonic() >= deadline and cycle > 0:
                break
            cycle += 1
            snap = await _execute_endurance_cycle(
                cycle=cycle,
                cfg=cfg,
                chaos_every_n=chaos_every_n,
                last_total=last_total,
            )
            last_total = snap.total_checks
            snapshots.append(snap)
            if jsonl_log is not None:
                jsonl_log.parent.mkdir(parents=True, exist_ok=True)
                with jsonl_log.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(snap.to_json_dict()) + "\n")

            if max_cycles is not None and cycle >= max_cycles:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=min(interval_seconds, remaining))
    finally:
        for sig in installed_signals:
            with contextlib.suppress(NotImplementedError):
                loop.remove_signal_handler(sig)

    return evaluate_endurance_window(
        snapshots,
        started_at_utc=started,
        finished_at_utc=utc_now(),
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Integrena Continuous Multi-Day Endurance & Drift Watchdog"
    )
    parser.add_argument("--duration-hours", type=float, default=24.0)
    parser.add_argument("--interval-seconds", type=float, default=300.0)
    parser.add_argument("--max-cycles", type=int, default=None)
    parser.add_argument("--chaos-every-n", type=int, default=6)
    parser.add_argument("--jsonl-log", type=Path, default=None)
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument("--output-md", type=Path, default=None)
    args = parser.parse_args(argv)
    report = asyncio.run(
        run_endurance_watchdog(
            duration_hours=args.duration_hours,
            interval_seconds=args.interval_seconds,
            max_cycles=args.max_cycles,
            chaos_every_n=args.chaos_every_n,
            jsonl_log=args.jsonl_log,
        )
    )
    markdown = report.write_outputs(output_json=args.output_json, output_md=args.output_md)
    sys.stdout.write(markdown)
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
