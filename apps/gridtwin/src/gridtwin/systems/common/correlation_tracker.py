"""Trace-Primary correlation, trace_id lineage, idempotency, and latency SLA reconciliation tracker."""

from __future__ import annotations

import math
import threading
from collections import deque
from datetime import UTC, datetime

from gridtwin.domain.ports import (
    CorrelationDirection,
    CorrelationLane,
    CorrelationRecord,
    TraceCorrelationSummary,
)

DEFAULT_CORRELATION_BUFFER_SIZE = 10_000
DEFAULT_SLA_BUDGET_MS = 5_000.0


def _percentile(sorted_values: list[float], pct: float) -> float:
    """Compute exact nearest-rank percentile on a non-empty sorted list."""
    if not sorted_values:
        return 0.0
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return sorted_values[min(rank - 1, len(sorted_values) - 1)]


class CorrelationTracker:
    """Thread-safe bounded tracker correlating outbound GridTwin emissions with downstream receipts."""

    def __init__(
        self,
        *,
        max_records: int = DEFAULT_CORRELATION_BUFFER_SIZE,
        sla_budget_ms: float = DEFAULT_SLA_BUDGET_MS,
    ) -> None:
        if isinstance(max_records, bool) or max_records < 1:
            raise ValueError("max_records must be an int >= 1")
        if (
            isinstance(sla_budget_ms, bool)
            or not math.isfinite(sla_budget_ms)
            or sla_budget_ms <= 0.0
        ):
            raise ValueError("sla_budget_ms must be finite and > 0")
        self._max_records = max_records
        self._sla_budget_ms = sla_budget_ms
        self._lock = threading.Lock()
        self._seq = 0
        self._emitted_times: dict[str, datetime] = {}
        self._emitted_order: deque[str] = deque()
        self._records: deque[CorrelationRecord] = deque(maxlen=max_records)
        self._emitted_count = 0
        self._received_count = 0
        self._matched_count = 0
        self._trace_propagated_count = 0
        self._duplicate_side_effects = 0
        self._latencies_ms: deque[float] = deque(maxlen=max_records)

    def next_correlation_id(self, *, prefix: str = "gtn-corr") -> str:
        """Generate a deterministic monotonically increasing external correlation_id."""
        with self._lock:
            self._seq += 1
            return f"{prefix}-{self._seq:06d}"

    def record_emitted(
        self,
        correlation_id: str,
        *,
        component_id: str,
        lane: CorrelationLane,
        recorded_at_utc: datetime,
        trace_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> CorrelationRecord:
        """Record an outbound GridTwin event carrying an external ``correlation_id``."""
        ts = recorded_at_utc.astimezone(UTC)
        clean_corr = correlation_id.strip()
        clean_trace = trace_id.strip() if trace_id and trace_id.strip() else None
        clean_idem = (
            idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None
        )
        rec = CorrelationRecord(
            correlation_id=clean_corr,
            trace_id=clean_trace,
            idempotency_key=clean_idem,
            component_id=component_id,
            lane=lane,
            direction=CorrelationDirection.EMITTED,
            recorded_at_utc=ts,
        )
        with self._lock:
            self._emitted_count += 1
            if clean_corr:
                if clean_corr not in self._emitted_times:
                    self._emitted_order.append(clean_corr)
                self._emitted_times[clean_corr] = ts
                while len(self._emitted_order) > self._max_records:
                    evicted = self._emitted_order.popleft()
                    self._emitted_times.pop(evicted, None)
            self._records.append(rec)
        return rec

    def record_received(
        self,
        correlation_id: str,
        *,
        component_id: str,
        lane: CorrelationLane,
        recorded_at_utc: datetime,
        trace_id: str | None = None,
        idempotency_key: str | None = None,
        latency_ms: float | None = None,
        is_duplicate: bool = False,
    ) -> CorrelationRecord:
        """Record a downstream reception, matching ``correlation_id`` and verifying ``trace_id``."""
        ts = recorded_at_utc.astimezone(UTC)
        clean_corr = correlation_id.strip()
        clean_trace = trace_id.strip() if trace_id and trace_id.strip() else None
        clean_idem = (
            idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None
        )

        with self._lock:
            emitted_at = self._emitted_times.get(clean_corr) if clean_corr else None
            resolved_latency = latency_ms
            if resolved_latency is None and emitted_at is not None:
                resolved_latency = max(0.0, (ts - emitted_at).total_seconds() * 1000.0)
            if resolved_latency is not None and math.isfinite(resolved_latency):
                self._latencies_ms.append(max(0.0, resolved_latency))

            self._received_count += 1
            if emitted_at is not None:
                self._matched_count += 1
            if clean_trace is not None:
                self._trace_propagated_count += 1
            if is_duplicate:
                self._duplicate_side_effects += 1

            rec = CorrelationRecord(
                correlation_id=clean_corr,
                trace_id=clean_trace,
                idempotency_key=clean_idem,
                component_id=component_id,
                lane=lane,
                direction=CorrelationDirection.RECEIVED,
                recorded_at_utc=ts,
                latency_ms=resolved_latency,
                is_duplicate=is_duplicate,
            )
            self._records.append(rec)
        return rec

    def summarize(self) -> TraceCorrelationSummary:
        """Return end-to-end correlation match %, trace propagation %, duplicates, and p95/p99 latency."""
        with self._lock:
            emitted = self._emitted_count
            received = self._received_count
            matched = self._matched_count
            traced = self._trace_propagated_count
            dups = self._duplicate_side_effects
            sorted_lat = sorted(self._latencies_ms)

        match_pct = (matched / received * 100.0) if received > 0 else 100.0
        trace_pct = (traced / received * 100.0) if received > 0 else 100.0
        p95 = _percentile(sorted_lat, 95.0)
        p99 = _percentile(sorted_lat, 99.0)
        sla_ok = (p95 <= self._sla_budget_ms) and (dups == 0)

        return TraceCorrelationSummary(
            emitted_count=emitted,
            received_count=received,
            matched_correlation_count=matched,
            trace_propagated_count=traced,
            correlation_chain_matched_pct=match_pct,
            trace_propagation_pct=trace_pct,
            duplicate_side_effects=dups,
            p95_latency_ms=p95,
            p99_latency_ms=p99,
            sla_within_budget=sla_ok,
        )

    def recent_records(self, *, limit: int = 100) -> tuple[CorrelationRecord, ...]:
        capped = max(1, limit)
        with self._lock:
            items = list(self._records)
        return tuple(items[-capped:])

    def reset(self) -> None:
        with self._lock:
            self._seq = 0
            self._emitted_times.clear()
            self._emitted_order.clear()
            self._records.clear()
            self._emitted_count = 0
            self._received_count = 0
            self._matched_count = 0
            self._trace_propagated_count = 0
            self._duplicate_side_effects = 0
            self._latencies_ms.clear()


__all__ = [
    "DEFAULT_CORRELATION_BUFFER_SIZE",
    "DEFAULT_SLA_BUDGET_MS",
    "CorrelationTracker",
]
