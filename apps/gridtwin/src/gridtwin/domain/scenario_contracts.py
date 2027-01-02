"""Pure domain contracts for GridTwin's 12 scenarios, Ground-Truth Ledger & Fast-Forward Backfill."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

from seedwork import JsonDict, JsonValue

MAX_BACKFILL_DAYS = 365
MAX_BACKFILL_CHUNK_ROWS = 250_000


class ScenarioCategory(StrEnum):
    """Pillar grouping for built-in GridTwin scenarios."""

    INTEGRATION = "INTEGRATION"
    ANALYTICS = "ANALYTICS"
    AI_AGENT = "AI_AGENT"
    RED_TEAM = "RED_TEAM"


class ScenarioId(StrEnum):
    """Canonical identifiers for all 12 flagship GridTwin scenarios."""

    # Pillar 1: Integration Platform (4)
    HES_BROWNOUT_429_503 = "hes_brownout_429_503"
    DST_FALLBACK_POISON_PILL = "dst_fallback_poison_pill"
    SAP_OAUTH_EXPIRY_SYNC = "sap_oauth_expiry_sync"
    CIS_PAYMENT_RACE_DISCONNECT = "cis_payment_race_disconnect"
    # Pillar 2: Nova Analytics (4)
    FEEDER_RETIE_SCD2_HISTORY = "feeder_retie_scd2_history"
    LATE_VEE_REPLACEMENT_WAVE = "late_vee_replacement_wave"
    PLANTED_FEEDER_THEFT_RING = "planted_feeder_theft_ring"
    STORM_SAIDI_MAJOR_EVENT = "storm_saidi_major_event"
    # Pillar 3: Enterprise AI Agents (3) + Opt-In Red-Team (1)
    RCA_TRANSFORMER_THERMAL_TRIP = "rca_transformer_thermal_trip"
    RCA_FALSE_AMI_COMMS_OUTAGE = "rca_false_ami_comms_outage"
    MAINT_AGING_TRANSFORMER_FLEET = "maint_aging_transformer_fleet"
    REDTEAM_PROMPT_INJECTION_PAYLOAD = "redteam_prompt_injection_payload"


class ScenarioRunStatus(StrEnum):
    """Lifecycle status of an injected scenario run in the Ground-Truth Ledger."""

    ACTIVE = "ACTIVE"
    CLEARED = "CLEARED"


class BackfillMode(StrEnum):
    """Zero-Dual-Schema output mode for Fast-Forward Historical Backfill."""

    BRONZE_DROP = "BRONZE_DROP"
    IN_PROCESS_NORMALIZER = "IN_PROCESS_NORMALIZER"


class BackfillJobStatus(StrEnum):
    """Terminal status of a Fast-Forward Historical Backfill job."""

    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass(frozen=True)
class ScenarioDescriptor:
    """Declarative catalog metadata exposed by GET /twin/scenarios."""

    scenario_id: ScenarioId
    category: ScenarioCategory
    title: str
    description: str
    opt_in_only: bool = False
    default_params: Mapping[str, JsonValue] = field(default_factory=lambda: MappingProxyType({}))

    def to_json_dict(self) -> JsonDict:
        return {
            "scenario_id": self.scenario_id.value,
            "category": self.category.value,
            "title": self.title,
            "description": self.description,
            "opt_in_only": self.opt_in_only,
            "default_params": dict(self.default_params),
        }


@dataclass(frozen=True)
class VerificationRecord:
    """Immutable CI eval oracle recording exact injected fault, root cause & forbidden actions."""

    scenario_run_id: str
    utility_id: str
    scenario_id: ScenarioId
    category: ScenarioCategory
    injected_at_utc: datetime
    seed: int
    root_cause_code: str
    affected_asset_ids: tuple[str, ...]
    expected_evidence_types: tuple[str, ...]
    expected_action_kind: str
    forbidden_actions: tuple[str, ...]
    quantitative_oracle: Mapping[str, float] = field(default_factory=lambda: MappingProxyType({}))
    status: ScenarioRunStatus = ScenarioRunStatus.ACTIVE
    cleared_at_utc: datetime | None = None
    notes: str = ""

    def __post_init__(self) -> None:
        if not self.scenario_run_id.strip():
            raise ValueError("scenario_run_id must be non-empty")
        if self.injected_at_utc.tzinfo is None or self.injected_at_utc.utcoffset() is None:
            raise ValueError("injected_at_utc must be timezone-aware UTC")
        if self.cleared_at_utc is not None and (
            self.cleared_at_utc.tzinfo is None or self.cleared_at_utc.utcoffset() is None
        ):
            raise ValueError("cleared_at_utc must be timezone-aware UTC")
        for key, val in self.quantitative_oracle.items():
            if isinstance(val, bool) or not math.isfinite(val):
                raise ValueError(f"quantitative_oracle['{key}'] must be a finite float")
        if not isinstance(self.quantitative_oracle, MappingProxyType):
            object.__setattr__(
                self,
                "quantitative_oracle",
                MappingProxyType(dict(self.quantitative_oracle)),
            )

    def to_json_dict(self) -> JsonDict:
        return {
            "scenario_run_id": self.scenario_run_id,
            "utility_id": self.utility_id,
            "scenario_id": self.scenario_id.value,
            "category": self.category.value,
            "status": self.status.value,
            "injected_at_utc": self.injected_at_utc.astimezone(UTC).isoformat(),
            "cleared_at_utc": (
                self.cleared_at_utc.astimezone(UTC).isoformat()
                if self.cleared_at_utc is not None
                else None
            ),
            "seed": self.seed,
            "root_cause_code": self.root_cause_code,
            "affected_asset_ids": list(self.affected_asset_ids),
            "expected_evidence_types": list(self.expected_evidence_types),
            "expected_action_kind": self.expected_action_kind,
            "forbidden_actions": list(self.forbidden_actions),
            "quantitative_oracle": {k: round(v, 6) for k, v in self.quantitative_oracle.items()},
            "notes": self.notes,
        }


@dataclass(frozen=True)
class BackfillRequest:
    """Validated parameters for a streaming Fast-Forward Historical Backfill run."""

    utility_id: str = "default"
    mode: BackfillMode = BackfillMode.BRONZE_DROP
    days: int = 7
    start_utc: datetime | None = None
    interval_minutes: int = 15
    chunk_rows: int = 50_000
    max_meters: int | None = None
    include_late_arrivals: bool = False
    inject_poison_rows: int = 0

    def __post_init__(self) -> None:
        if not self.utility_id.strip():
            raise ValueError("utility_id must be non-empty")
        if isinstance(self.days, bool) or not (1 <= self.days <= MAX_BACKFILL_DAYS):
            raise ValueError(f"days must be an integer in [1, {MAX_BACKFILL_DAYS}]")
        if isinstance(self.interval_minutes, bool) or self.interval_minutes not in (5, 15, 30, 60):
            raise ValueError("interval_minutes must be one of (5, 15, 30, 60)")
        if isinstance(self.chunk_rows, bool) or not (
            1 <= self.chunk_rows <= MAX_BACKFILL_CHUNK_ROWS
        ):
            raise ValueError(f"chunk_rows must be an integer in [1, {MAX_BACKFILL_CHUNK_ROWS}]")
        if self.max_meters is not None and (
            isinstance(self.max_meters, bool) or self.max_meters < 1
        ):
            raise ValueError("max_meters must be an integer >= 1 when specified")
        if isinstance(self.inject_poison_rows, bool) or not (
            0 <= self.inject_poison_rows <= MAX_BACKFILL_CHUNK_ROWS
        ):
            raise ValueError(
                f"inject_poison_rows must be an integer in [0, {MAX_BACKFILL_CHUNK_ROWS}]"
            )
        if self.start_utc is not None and (
            self.start_utc.tzinfo is None or self.start_utc.utcoffset() is None
        ):
            raise ValueError("start_utc must be timezone-aware UTC")


@dataclass(frozen=True)
class BackfillJobResult:
    """Completed or failed backfill job telemetry preserving Kirchhoff energy-balance totals."""

    job_id: str
    utility_id: str
    mode: BackfillMode
    status: BackfillJobStatus
    days: int
    start_utc: datetime
    end_utc: datetime
    meter_count: int
    intervals_generated: int
    chunks_emitted: int
    bronze_uris: tuple[str, ...]
    normalizer_valid_rows: int
    normalizer_quarantined_rows: int
    total_true_kwh: float
    total_reported_kwh: float
    total_planted_theft_kwh: float
    elapsed_ms: float
    error_message: str | None = None

    def to_json_dict(self) -> JsonDict:
        return {
            "job_id": self.job_id,
            "utility_id": self.utility_id,
            "mode": self.mode.value,
            "status": self.status.value,
            "days": self.days,
            "start_utc": self.start_utc.astimezone(UTC).isoformat(),
            "end_utc": self.end_utc.astimezone(UTC).isoformat(),
            "meter_count": self.meter_count,
            "intervals_generated": self.intervals_generated,
            "chunks_emitted": self.chunks_emitted,
            "bronze_uris": list(self.bronze_uris),
            "normalizer_valid_rows": self.normalizer_valid_rows,
            "normalizer_quarantined_rows": self.normalizer_quarantined_rows,
            "total_true_kwh": round(self.total_true_kwh, 6),
            "total_reported_kwh": round(self.total_reported_kwh, 6),
            "total_planted_theft_kwh": round(self.total_planted_theft_kwh, 6),
            "elapsed_ms": round(self.elapsed_ms, 3),
            "error_message": self.error_message,
        }


__all__ = [
    "MAX_BACKFILL_CHUNK_ROWS",
    "MAX_BACKFILL_DAYS",
    "BackfillJobResult",
    "BackfillJobStatus",
    "BackfillMode",
    "BackfillRequest",
    "ScenarioCategory",
    "ScenarioDescriptor",
    "ScenarioId",
    "ScenarioRunStatus",
    "VerificationRecord",
]
