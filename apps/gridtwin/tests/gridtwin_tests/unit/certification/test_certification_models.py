"""Unit tests for GridTwin Certification models, config, client helpers, and CLI parsing."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from gridtwin.certification.cli import parse_args
from gridtwin.certification.client import (
    CertificationConfig,
    LiveCellClient,
    OperatorRole,
    role_credentials,
)
from gridtwin.certification.models import (
    CertificationProfile,
    CertificationReport,
    FlowCategory,
    SlaCheckResult,
)


@pytest.mark.unit
def test_certification_report_renders_passing_scorecard(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 29, 4, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 29, 4, 0, 12, tzinfo=UTC)
    checks = (
        SlaCheckResult(
            check_id="FLOW-01",
            name="Master Sync",
            category=FlowCategory.SYNC_BATCH,
            passed=True,
            actual_ms=1250.4,
            sla_ms=30_000.0,
            summary="COMPLETED, orphans=0",
            metrics={"fk_orphans": 0},
        ),
        SlaCheckResult(
            check_id="FLOW-04",
            name="Outage Stream",
            category=FlowCategory.REALTIME_STREAM,
            passed=True,
            actual_ms=620.0,
            sla_ms=5_000.0,
            summary="10/10 delivered",
            metrics={"oms_delivered_delta": 10},
        ),
    )
    report = CertificationReport(
        profile=CertificationProfile.FULL,
        started_at_utc=t0,
        finished_at_utc=t1,
        checks=checks,
    )
    assert report.all_passed is True
    assert report.passed_count == 2
    assert report.total_count == 2
    assert report.duration_seconds == 12.0

    out_json = tmp_path / "nested" / "report.json"
    out_md = tmp_path / "nested" / "report.md"
    md = report.write_outputs(output_json=out_json, output_md=out_md)
    assert "**PASS**" in md
    assert "FLOW-01" in md
    assert "FLOW-04" in md
    parsed = json.loads(out_json.read_text(encoding="utf-8"))
    assert parsed["all_passed"] is True
    assert parsed["profile"] == "full"
    assert out_md.read_text(encoding="utf-8") == md


@pytest.mark.unit
def test_certification_report_marks_failure_when_any_check_fails() -> None:
    t0 = datetime(2026, 12, 29, 4, 0, 0, tzinfo=UTC)
    bad = SlaCheckResult(
        check_id="FLOW-02",
        name="Webhook Burst",
        category=FlowCategory.WEBHOOK_REALTIME,
        passed=False,
        actual_ms=16_500.0,
        sla_ms=15_000.0,
        summary="Exceeded SLA",
    )
    assert bad.within_sla is False
    report = CertificationReport(
        profile=CertificationProfile.SMOKE,
        started_at_utc=t0,
        finished_at_utc=t0,
        checks=(bad,),
    )
    assert report.all_passed is False
    assert "**FAIL**" in report.to_markdown()


@pytest.mark.unit
def test_certification_cli_parse_args_defaults_to_full_profile() -> None:
    args = parse_args([])
    assert args.profile == "full"
    assert args.output_json is None
    assert args.output_md is None
    exh = parse_args(["--profile", "exhaustive"])
    assert exh.profile == "exhaustive"


@pytest.mark.unit
def test_certification_config_from_env_resolves_overrides() -> None:
    cfg = CertificationConfig.from_env(
        {
            "INTEGRENA_CERT_API_URL": "http://api.local:8000/",
            "INTEGRENA_CELL_TIMEZONE": "America/New_York",
        }
    )
    assert cfg.api_base_url == "http://api.local:8000"
    assert cfg.utility_timezone == "America/New_York"
    assert role_credentials(OperatorRole.ADMIN)[0] == "admin@utility.local"


@pytest.mark.unit
def test_live_cell_client_reads_secrets_signs_hmac(tmp_path: Path) -> None:
    secret_file = tmp_path / "sap_hmac"
    secret_file.write_text("super-secret-value\n", encoding="utf-8")
    client = LiveCellClient(CertificationConfig(secrets_dirs=(tmp_path,)))
    assert client.read_secret("sap_hmac") == "super-secret-value"
    with pytest.raises(FileNotFoundError):
        client.read_secret("missing_secret")
    sig = client.sign_hmac(secret="super-secret-value", timestamp_unix=1700000000, body=b"{}")
    assert len(sig) == 64
    assert all(ch in "0123456789abcdef" for ch in sig)
    with pytest.raises(RuntimeError, match="context manager"):
        _ = client.http


@pytest.mark.unit
@pytest.mark.asyncio
async def test_live_cell_client_guards_uninitialized_resources() -> None:
    client = LiveCellClient(CertificationConfig())
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.fetch_scalar_int("SELECT 1")
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.fetch_first_row("SELECT 1")
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.fetch_strings("SELECT 1")
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.execute_sql("SELECT 1")
    with pytest.raises(RuntimeError, match="Kafka publisher"):
        await client.publish_kafka(
            topic="t", partition_key="k", payload_bytes=b"{}", event_type="e"
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_live_cell_client_caches_oidc_tokens_per_role() -> None:
    calls = 0
    app = FastAPI()

    @app.post("/token")
    async def token_endpoint() -> dict[str, str]:
        nonlocal calls
        calls += 1
        return {"access_token": f"jwt-token-{calls}"}

    client = LiveCellClient(CertificationConfig(keycloak_token_url="http://idp.test/token"))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://idp.test") as http:
        client._http = http
        hdr1 = await client.auth_headers(OperatorRole.ADMIN)
        hdr2 = await client.auth_headers(OperatorRole.ADMIN)
        assert hdr1 == {"Authorization": "Bearer jwt-token-1"}
        assert hdr2 == hdr1
        assert calls == 1
