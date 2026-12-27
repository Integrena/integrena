"""Thread-safe bounded VerificationLedger storing machine-verifiable CI eval oracles."""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import replace
from datetime import UTC, datetime

from gridtwin.domain.scenario_contracts import (
    ScenarioCategory,
    ScenarioRunStatus,
    VerificationRecord,
)
from seedwork import DomainError, JsonDict, NotFoundError, Result

DEFAULT_LEDGER_CAPACITY = 1_000


class VerificationLedger:
    """Bounded in-memory ledger of injected GridTwin scenarios & quantitative eval oracles."""

    def __init__(self, *, max_records: int = DEFAULT_LEDGER_CAPACITY) -> None:
        if isinstance(max_records, bool) or max_records < 1:
            raise ValueError("max_records must be an integer >= 1")
        self._max_records = max_records
        self._lock = threading.RLock()
        self._seq = 0
        self._records: OrderedDict[str, VerificationRecord] = OrderedDict()

    def next_run_id(self) -> str:
        """Generate a deterministic GridTwin scenario run identifier (ig_gtn_*)."""
        with self._lock:
            self._seq += 1
            return f"ig_gtn_{self._seq:06d}"

    def append(self, record: VerificationRecord) -> VerificationRecord:
        with self._lock:
            self._records[record.scenario_run_id] = record
            self._records.move_to_end(record.scenario_run_id)
            while len(self._records) > self._max_records:
                self._records.popitem(last=False)
            return record

    def get(self, scenario_run_id: str) -> Result[VerificationRecord, DomainError]:
        cleaned = scenario_run_id.strip()
        with self._lock:
            rec = self._records.get(cleaned)
            if rec is None:
                return Result.fail(
                    NotFoundError(
                        code="SCENARIO_RUN_NOT_FOUND",
                        message=f"Unknown scenario_run_id '{scenario_run_id}'.",
                        remediation_hint="Query GET /twin/verification to inspect active/recent runs.",
                    )
                )
            return Result.ok(rec)

    def mark_cleared(
        self,
        scenario_run_id: str,
        *,
        cleared_at_utc: datetime,
    ) -> Result[VerificationRecord, DomainError]:
        ts = cleared_at_utc.astimezone(UTC)
        cleaned = scenario_run_id.strip()
        with self._lock:
            existing = self._records.get(cleaned)
            if existing is None:
                return Result.fail(
                    NotFoundError(
                        code="SCENARIO_RUN_NOT_FOUND",
                        message=f"Unknown scenario_run_id '{scenario_run_id}'.",
                        remediation_hint="Query GET /twin/verification to inspect active/recent runs.",
                    )
                )
            updated = replace(
                existing,
                status=ScenarioRunStatus.CLEARED,
                cleared_at_utc=ts,
            )
            self._records[cleaned] = updated
            return Result.ok(updated)

    def list_records(
        self,
        *,
        category: ScenarioCategory | None = None,
        utility_id: str | None = None,
        active_only: bool = False,
    ) -> tuple[VerificationRecord, ...]:
        with self._lock:
            items = list(self._records.values())
        filtered: list[VerificationRecord] = []
        for rec in items:
            if category is not None and rec.category is not category:
                continue
            if utility_id is not None and rec.utility_id != utility_id:
                continue
            if active_only and rec.status is not ScenarioRunStatus.ACTIVE:
                continue
            filtered.append(rec)
        return tuple(filtered)

    def export_eval_payload(
        self,
        *,
        category: ScenarioCategory | None = None,
        utility_id: str | None = None,
        active_only: bool = False,
    ) -> JsonDict:
        """Export structured JSON eval oracle payload for AI Agent CI suites and Studio UI."""
        records = self.list_records(
            category=category,
            utility_id=utility_id,
            active_only=active_only,
        )
        return {
            "total": len(records),
            "active_count": sum(1 for r in records if r.status is ScenarioRunStatus.ACTIVE),
            "records": [r.to_json_dict() for r in records],
        }

    def reset(self) -> None:
        with self._lock:
            self._seq = 0
            self._records.clear()


__all__ = ["DEFAULT_LEDGER_CAPACITY", "VerificationLedger"]
