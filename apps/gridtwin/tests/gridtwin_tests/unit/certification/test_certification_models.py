"""Unit tests for GridTwin Certification models, SLA evaluation, and CLI parsing."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from gridtwin.certification.cli import parse_args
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
