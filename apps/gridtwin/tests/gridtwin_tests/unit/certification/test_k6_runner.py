"""Unit tests for Grafana k6 runner summary parsing, profile SLAs, and Linux/macOS networking."""

from __future__ import annotations

from pathlib import Path

import pytest

from gridtwin.certification.client import SAP_WEBHOOK_SECRET_REF, CertificationConfig
from gridtwin.certification.k6_runner import (
    LOAD_SCENARIOS,
    SOAK_SCENARIOS,
    _read_webhook_secret,
    parse_k6_summary,
    resolve_docker_network_and_api_url,
)

_REPO_ROOT = Path(__file__).resolve().parents[6]
_K6_DIR = _REPO_ROOT / "apps" / "gridtwin" / "load" / "k6"


@pytest.mark.unit
def test_parse_k6_summary_extracts_metrics() -> None:
    raw = {
        "metrics": {
            "http_reqs": {"count": 1500, "rate": 100.0},
            "http_req_failed": {"value": 0.0002},
            "http_req_duration": {"p(95)": 42.5, "p(99)": 88.1},
            "checks": {"value": 0.9998},
        }
    }
    stats = parse_k6_summary(raw)
    assert stats["requests"] == 1500.0
    assert stats["rps"] == 100.0
    assert stats["failed_rate"] == pytest.approx(0.0002)
    assert stats["p95_ms"] == pytest.approx(42.5)
    assert stats["p99_ms"] == pytest.approx(88.1)
    assert stats["checks_rate"] == pytest.approx(0.9998)


@pytest.mark.unit
def test_all_k6_scripts_enforce_99_9_percent_uptime_threshold() -> None:
    for spec in LOAD_SCENARIOS + SOAK_SCENARIOS:
        script_path = _K6_DIR / spec.script_name
        assert script_path.is_file(), f"Missing k6 script: {script_path}"
        content = script_path.read_text(encoding="utf-8")
        assert "http_req_failed: ['rate<0.001']" in content


@pytest.mark.unit
def test_k6_webhook_sla_calibrates_per_profile() -> None:
    webhook_spec = LOAD_SCENARIOS[0]
    assert webhook_spec.sla_for_profile("local") == 400.0
    assert webhook_spec.sla_for_profile("ci") == 250.0
    assert webhook_spec.sla_for_profile("prod") == 250.0


@pytest.mark.unit
def test_resolve_docker_network_linux_uses_host_network() -> None:
    flags, url = resolve_docker_network_and_api_url("http://127.0.0.1:8000", platform_name="linux")
    assert flags == ["--network", "host"]
    assert url == "http://127.0.0.1:8000"


@pytest.mark.unit
def test_resolve_docker_network_darwin_uses_host_docker_internal() -> None:
    flags, url = resolve_docker_network_and_api_url("http://127.0.0.1:8000", platform_name="darwin")
    assert flags == ["--add-host=host.docker.internal:host-gateway"]
    assert url == "http://host.docker.internal:8000"


@pytest.mark.unit
def test_parse_k6_summary_handles_nested_values_missing_metrics() -> None:
    missing = parse_k6_summary({})
    assert missing["failed_rate"] == 1.0
    assert missing["requests"] == 0.0

    nested = parse_k6_summary(
        {
            "metrics": {
                "http_reqs": {"values": {"count": 42, "rate": 7.5}},
                "http_req_duration": {"values": {"p(95)": 12.0, "p(99)": 20.0}},
                "http_req_failed": "malformed",
                "checks": {"value": True},
            }
        }
    )
    assert nested["requests"] == 42.0
    assert nested["p95_ms"] == 12.0
    assert nested["failed_rate"] == 0.0
    assert nested["checks_rate"] == 1.0


@pytest.mark.unit
def test_read_webhook_secret_resolves_file_or_raises(tmp_path: Path) -> None:
    empty_cfg = CertificationConfig(secrets_dirs=(tmp_path,))
    with pytest.raises(FileNotFoundError):
        _read_webhook_secret(empty_cfg)
    (tmp_path / SAP_WEBHOOK_SECRET_REF).write_text("hmac-val\n", encoding="utf-8")
    assert _read_webhook_secret(empty_cfg) == "hmac-val"
