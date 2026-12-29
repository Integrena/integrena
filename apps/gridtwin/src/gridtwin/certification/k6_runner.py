"""Grafana k6 load, burst, and 99.9% uptime soak launcher with Actual-vs-SLA scorecard."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import httpx

from gridtwin.certification.client import (
    SAP_WEBHOOK_SECRET_REF,
    CertificationConfig,
    OperatorRole,
    role_credentials,
)
from gridtwin.certification.models import (
    CertificationProfile,
    CertificationReport,
    FlowCategory,
    SlaCheckResult,
)
from seedwork import utc_now

K6_DOCKER_IMAGE = "grafana/k6:0.57.0"
_REPO_ROOT = Path(__file__).resolve().parents[5]
_K6_SCRIPTS_DIR = _REPO_ROOT / "apps" / "gridtwin" / "load" / "k6"


@dataclass(frozen=True, slots=True)
class K6ScenarioSpec:
    """Declarative specification for one k6 load/soak script and its profile-calibrated p95 SLA."""

    check_id: str
    name: str
    script_name: str
    local_sla_p95_ms: float
    ci_prod_sla_p95_ms: float

    def sla_for_profile(self, profile: str) -> float:
        return self.local_sla_p95_ms if profile.lower() == "local" else self.ci_prod_sla_p95_ms


LOAD_SCENARIOS: tuple[K6ScenarioSpec, ...] = (
    K6ScenarioSpec(
        check_id="LOAD-01",
        name="Signed DATA Webhook Burst (k6)",
        script_name="webhook_burst.js",
        local_sla_p95_ms=400.0,
        ci_prod_sla_p95_ms=250.0,
    ),
    K6ScenarioSpec(
        check_id="LOAD-02",
        name="Authenticated Workflows Catalog Storm (k6)",
        script_name="catalog_storm.js",
        local_sla_p95_ms=150.0,
        ci_prod_sla_p95_ms=150.0,
    ),
)

SOAK_SCENARIOS: tuple[K6ScenarioSpec, ...] = (
    K6ScenarioSpec(
        check_id="SOAK-01",
        name="99.9% Uptime Mixed-Traffic Soak (k6)",
        script_name="mixed_soak_999.js",
        local_sla_p95_ms=300.0,
        ci_prod_sla_p95_ms=300.0,
    ),
)


def parse_k6_summary(summary_data: Mapping[str, object]) -> dict[str, float]:
    """Extract normalized throughput, latency, error rate, and check pass rate from k6 JSON."""
    metrics_raw = summary_data.get("metrics")
    if not isinstance(metrics_raw, dict):
        return {
            "requests": 0.0,
            "rps": 0.0,
            "failed_rate": 1.0,
            "p95_ms": 0.0,
            "p99_ms": 0.0,
            "checks_rate": 0.0,
        }

    def _metric_val(metric_name: str, key: str, default: float = 0.0) -> float:
        entry = metrics_raw.get(metric_name)
        if not isinstance(entry, dict):
            return default
        val = entry.get(key)
        if val is None and isinstance(entry.get("values"), dict):
            val = entry["values"].get(key)
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            return float(val)
        return default

    return {
        "requests": _metric_val("http_reqs", "count"),
        "rps": _metric_val("http_reqs", "rate"),
        "failed_rate": _metric_val("http_req_failed", "value", default=0.0),
        "p95_ms": _metric_val("http_req_duration", "p(95)"),
        "p99_ms": _metric_val("http_req_duration", "p(99)"),
        "checks_rate": _metric_val("checks", "value", default=1.0),
    }


def resolve_docker_network_and_api_url(
    api_base_url: str,
    *,
    platform_name: str | None = None,
) -> tuple[list[str], str]:
    """Choose Linux --network host (reaches 127.0.0.1) vs macOS/Windows host.docker.internal."""
    plat = sys.platform if platform_name is None else platform_name
    if plat.startswith("linux"):
        return ["--network", "host"], api_base_url
    rewritten = api_base_url.replace("127.0.0.1", "host.docker.internal").replace(
        "localhost", "host.docker.internal"
    )
    return ["--add-host=host.docker.internal:host-gateway"], rewritten


def _read_webhook_secret(cfg: CertificationConfig) -> str:
    for base_dir in cfg.secrets_dirs:
        candidate = base_dir / SAP_WEBHOOK_SECRET_REF
        if candidate.is_file():
            return str(candidate.read_text(encoding="utf-8").strip())
    raise FileNotFoundError(
        f"Webhook secret '{SAP_WEBHOOK_SECRET_REF}' not found in {cfg.secrets_dirs}"
    )


def _fetch_host_operator_token(cfg: CertificationConfig) -> str:
    """Fetch JWT via host localhost issuer so API issuer validation matches inside Docker k6."""
    username, default_password = role_credentials(OperatorRole.ADMIN)
    resp = httpx.post(
        cfg.keycloak_token_url,
        data={
            "grant_type": "password",
            "client_id": cfg.keycloak_client_id,
            "username": username,
            "password": os.environ.get("INTEGRENA_CERT_ADMIN_PASSWORD", default_password),
        },
        timeout=10.0,
    )
    resp.raise_for_status()
    return str(resp.json()["access_token"])


def _run_k6_script(
    spec: K6ScenarioSpec,
    *,
    profile: str,
    cfg: CertificationConfig,
    webhook_secret: str,
    operator_token: str,
) -> SlaCheckResult:
    t0 = time.perf_counter()
    native_k6 = shutil.which("k6")
    use_docker = native_k6 is None
    sla_p95_ms = spec.sla_for_profile(profile)

    with tempfile.TemporaryDirectory(prefix="integrena_k6_") as tmp_dir:
        summary_file = Path(tmp_dir) / "summary.json"
        if not use_docker and native_k6 is not None:
            env_vars = {
                "K6_PROFILE": profile,
                "API_BASE_URL": cfg.api_base_url,
                "OPERATOR_TOKEN": operator_token,
                "WEBHOOK_SECRET": webhook_secret,
            }
            cmd = [
                native_k6,
                "run",
                "--summary-export",
                str(summary_file),
                str(_K6_SCRIPTS_DIR / spec.script_name),
            ]
            run_env = {**os.environ, **env_vars}
        else:
            docker_bin = shutil.which("docker")
            if docker_bin is None:
                raise RuntimeError("Neither 'k6' nor 'docker' is installed on PATH.")
            net_flags, api_url = resolve_docker_network_and_api_url(cfg.api_base_url)
            env_vars = {
                "K6_PROFILE": profile,
                "API_BASE_URL": api_url,
                "OPERATOR_TOKEN": operator_token,
                "WEBHOOK_SECRET": webhook_secret,
            }
            cmd = [
                docker_bin,
                "run",
                "--rm",
                *net_flags,
                "-v",
                f"{_K6_SCRIPTS_DIR}:/scripts:ro",
                "-v",
                f"{tmp_dir}:/out",
            ]
            for key, val in env_vars.items():
                cmd.extend(["-e", f"{key}={val}"])
            cmd.extend(
                [
                    K6_DOCKER_IMAGE,
                    "run",
                    "--summary-export",
                    "/out/summary.json",
                    f"/scripts/{spec.script_name}",
                ]
            )
            run_env = dict(os.environ)

        proc = subprocess.run(cmd, env=run_env, capture_output=True, text=True, check=False)
        wall_ms = (time.perf_counter() - t0) * 1000.0
        stats: dict[str, float] = {
            "requests": 0.0,
            "rps": 0.0,
            "failed_rate": 1.0,
            "p95_ms": wall_ms,
            "p99_ms": wall_ms,
            "checks_rate": 0.0,
        }
        if summary_file.is_file():
            raw_json = json.loads(summary_file.read_text(encoding="utf-8"))
            if isinstance(raw_json, dict):
                stats = parse_k6_summary(raw_json)

        uptime_pct = (1.0 - stats["failed_rate"]) * 100.0
        passed = (
            proc.returncode == 0 and stats["failed_rate"] < 0.001 and stats["p95_ms"] <= sla_p95_ms
        )
        summary = (
            f"reqs={int(stats['requests'])}, rps={stats['rps']:.1f}/s, "
            f"uptime={uptime_pct:.3f}%, p95={stats['p95_ms']:.1f}ms, "
            f"p99={stats['p99_ms']:.1f}ms, rc={proc.returncode}"
        )
        return SlaCheckResult(
            check_id=spec.check_id,
            name=spec.name,
            category=FlowCategory.LOAD_SOAK_999,
            passed=passed,
            actual_ms=stats["p95_ms"],
            sla_ms=sla_p95_ms,
            summary=summary,
            metrics={
                "requests": int(stats["requests"]),
                "rps": round(stats["rps"], 2),
                "uptime_pct": round(uptime_pct, 4),
                "failed_rate": round(stats["failed_rate"], 6),
                "p95_ms": round(stats["p95_ms"], 2),
                "p99_ms": round(stats["p99_ms"], 2),
                "checks_rate": round(stats["checks_rate"], 4),
                "exit_code": proc.returncode,
            },
        )


def run_k6_suite(*, suite: str = "load", profile: str = "local") -> CertificationReport:
    """Execute the requested k6 load/soak scenarios and return a CertificationReport."""
    started = utc_now()
    cfg = CertificationConfig.from_env()
    webhook_secret = _read_webhook_secret(cfg)
    operator_token = _fetch_host_operator_token(cfg)
    scenarios: tuple[K6ScenarioSpec, ...]
    cert_profile: CertificationProfile
    if suite == "load":
        scenarios = LOAD_SCENARIOS
        cert_profile = CertificationProfile.LOAD
    elif suite == "soak":
        scenarios = SOAK_SCENARIOS
        cert_profile = CertificationProfile.SOAK
    else:
        scenarios = LOAD_SCENARIOS + SOAK_SCENARIOS
        cert_profile = CertificationProfile.FULL

    checks = tuple(
        _run_k6_script(
            spec,
            profile=profile,
            cfg=cfg,
            webhook_secret=webhook_secret,
            operator_token=operator_token,
        )
        for spec in scenarios
    )
    return CertificationReport(
        profile=cert_profile,
        started_at_utc=started,
        finished_at_utc=utc_now(),
        checks=checks,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Integrena Grafana k6 Load & 99.9% Soak Runner")
    parser.add_argument("--suite", choices=("load", "soak", "all"), default="load")
    parser.add_argument("--profile", choices=("local", "ci", "prod"), default="local")
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument("--output-md", type=Path, default=None)
    args = parser.parse_args(argv)
    report = run_k6_suite(suite=args.suite, profile=args.profile)
    markdown = report.write_outputs(output_json=args.output_json, output_md=args.output_md)
    sys.stdout.write(markdown)
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
