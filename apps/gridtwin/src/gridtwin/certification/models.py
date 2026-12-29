"""Typed DTOs and JSON/Markdown scorecard renderers for Integrena Live Certification."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from seedwork import JsonDict, JsonValue

type MetricScalar = str | int | float | bool


class CertificationProfile(StrEnum):
    """Execution depth for the unified cross-stack certification runner."""

    SMOKE = "smoke"
    FULL = "full"
    SCENARIOS = "scenarios"
    EXHAUSTIVE = "exhaustive"
    LOAD = "load"
    SOAK = "soak"
    CHAOS = "chaos"
    ENDURANCE = "endurance"


class FlowCategory(StrEnum):
    """All 6 Integrena data-flow categories plus security, exhaustive, load/soak, chaos & endurance."""

    SECURITY_NEGATIVE = "SECURITY_NEGATIVE"
    SYNC_BATCH = "FLOW_1_SYNC_BATCH"
    WEBHOOK_REALTIME = "FLOW_2_WEBHOOK_REALTIME"
    COMMAND_CALLBACK = "FLOW_3_COMMAND_CALLBACK"
    REALTIME_STREAM = "FLOW_4_REALTIME_STREAM"
    BULK_AMI = "FLOW_5_BULK_AMI"
    REPLAY_LINEAGE = "FLOW_6_REPLAY_LINEAGE"
    EXHAUSTIVE_WORKFLOWS = "EXHAUSTIVE_WORKFLOWS"
    ALL_SCENARIOS = "ALL_SCENARIOS"
    LOAD_SOAK_999 = "LOAD_SOAK_999"
    CHAOS_RESILIENCE = "CHAOS_RESILIENCE"
    CONTINUOUS_ENDURANCE = "CONTINUOUS_ENDURANCE"


@dataclass(frozen=True, slots=True)
class SlaCheckResult:
    """One measured E2E check comparing actual elapsed duration and invariants against SLA."""

    check_id: str
    name: str
    category: FlowCategory
    passed: bool
    actual_ms: float
    sla_ms: float
    summary: str
    metrics: Mapping[str, MetricScalar] = field(default_factory=dict)
    unit: str = "ms"

    @property
    def within_sla(self) -> bool:
        return self.actual_ms <= self.sla_ms

    def to_json_dict(self) -> JsonDict:
        metrics_json: dict[str, JsonValue] = dict(self.metrics)
        return {
            "check_id": self.check_id,
            "name": self.name,
            "category": self.category.value,
            "passed": self.passed,
            "within_sla": self.within_sla,
            "actual_ms": round(self.actual_ms, 2),
            "sla_ms": round(self.sla_ms, 2),
            "unit": self.unit,
            "summary": self.summary,
            "metrics": metrics_json,
        }


@dataclass(frozen=True, slots=True)
class CertificationReport:
    """Complete release-readiness certification report across all data flows and invariants."""

    profile: CertificationProfile
    started_at_utc: datetime
    finished_at_utc: datetime
    checks: tuple[SlaCheckResult, ...]

    @property
    def passed_count(self) -> int:
        return sum(1 for item in self.checks if item.passed)

    @property
    def total_count(self) -> int:
        return len(self.checks)

    @property
    def all_passed(self) -> bool:
        return bool(self.checks) and all(item.passed for item in self.checks)

    @property
    def duration_seconds(self) -> float:
        return max(0.0, (self.finished_at_utc - self.started_at_utc).total_seconds())

    def to_json_dict(self) -> JsonDict:
        return {
            "profile": self.profile.value,
            "all_passed": self.all_passed,
            "passed_count": self.passed_count,
            "total_count": self.total_count,
            "duration_seconds": round(self.duration_seconds, 2),
            "started_at_utc": self.started_at_utc.isoformat(),
            "finished_at_utc": self.finished_at_utc.isoformat(),
            "checks": [item.to_json_dict() for item in self.checks],
        }

    def to_markdown(self) -> str:
        verdict = "PASS" if self.all_passed else "FAIL"
        lines = [
            f"# Integrena Live Certification Scorecard ({self.profile.value.upper()}) — **{verdict}**",
            "",
            f"- **Checks Passed:** `{self.passed_count} / {self.total_count}`",
            f"- **Total Wall Time:** `{self.duration_seconds:.2f}s`",
            f"- **Executed UTC:** `{self.started_at_utc.isoformat()}`",
            "",
            "| Check ID | Flow Category | Check | Actual | SLA Target | Status | Details |",
            "| :---: | :--- | :--- | :---: | :---: | :---: | :--- |",
        ]
        for item in self.checks:
            status = "PASS" if item.passed else "FAIL"
            lines.append(
                f"| `{item.check_id}` | `{item.category.value}` | {item.name} "
                f"| `{item.actual_ms:.1f} {item.unit}` | `<= {item.sla_ms:.0f} {item.unit}` | **{status}** | {item.summary} |"
            )
        return "\n".join(lines) + "\n"

    def write_outputs(
        self,
        *,
        output_json: Path | None = None,
        output_md: Path | None = None,
    ) -> str:
        """Render Markdown scorecard and persist optional JSON and Markdown output files."""
        markdown = self.to_markdown()
        if output_json is not None:
            output_json.parent.mkdir(parents=True, exist_ok=True)
            output_json.write_text(
                json.dumps(self.to_json_dict(), indent=2) + "\n",
                encoding="utf-8",
            )
        if output_md is not None:
            output_md.parent.mkdir(parents=True, exist_ok=True)
            output_md.write_text(markdown, encoding="utf-8")
        return markdown
