"""Hexagonal domain ports and correlation contracts for FileDrop and Trace-Primary reconciliation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol

from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class FileDropReceipt:
    """Receipt returned after dropping a vendor Bronze batch file via FileDropPort."""

    uri: str
    bytes_written: int
    content_type: str


class FileDropPort(Protocol):
    """Outbound port for writing authentic vendor Bronze files to SFTP directories or Object Storage."""

    async def drop_file(
        self,
        *,
        relative_path: str,
        payload_bytes: bytes,
        content_type: str = "application/octet-stream",
    ) -> Result[FileDropReceipt, DomainError]: ...


class CorrelationDirection(StrEnum):
    """Whether a correlated event was emitted outbound by GridTwin or received back downstream."""

    EMITTED = "EMITTED"
    RECEIVED = "RECEIVED"


class CorrelationLane(StrEnum):
    """Logical integration lane tracked by Trace-Primary CorrelationTracker."""

    OUTAGE = "OUTAGE"
    BRONZE_FILE = "BRONZE_FILE"
    MDM_BATCH = "MDM_BATCH"
    WEBHOOK = "WEBHOOK"
    DEVICE_COMMAND = "DEVICE_COMMAND"


@dataclass(frozen=True)
class CorrelationRecord:
    """One tracked outbound emission or downstream reception with correlation & trace lineage."""

    correlation_id: str
    trace_id: str | None
    idempotency_key: str | None
    component_id: str
    lane: CorrelationLane
    direction: CorrelationDirection
    recorded_at_utc: datetime
    latency_ms: float | None = None
    is_duplicate: bool = False

    def to_json_dict(self) -> JsonDict:
        return {
            "correlation_id": self.correlation_id,
            "trace_id": self.trace_id,
            "idempotency_key": self.idempotency_key,
            "component_id": self.component_id,
            "lane": self.lane.value,
            "direction": self.direction.value,
            "recorded_at_utc": self.recorded_at_utc.astimezone(UTC).isoformat(),
            "latency_ms": round(self.latency_ms, 3) if self.latency_ms is not None else None,
            "is_duplicate": self.is_duplicate,
        }


@dataclass(frozen=True)
class TraceCorrelationSummary:
    """Trace-Primary correlation, idempotency, and latency SLA reconciliation summary."""

    emitted_count: int
    received_count: int
    matched_correlation_count: int
    trace_propagated_count: int
    correlation_chain_matched_pct: float
    trace_propagation_pct: float
    duplicate_side_effects: int
    p95_latency_ms: float
    p99_latency_ms: float
    sla_within_budget: bool

    def to_json_dict(self) -> JsonDict:
        return {
            "emitted_count": self.emitted_count,
            "received_count": self.received_count,
            "matched_correlation_count": self.matched_correlation_count,
            "trace_propagated_count": self.trace_propagated_count,
            "correlation_chain_matched_pct": round(self.correlation_chain_matched_pct, 2),
            "trace_propagation_pct": round(self.trace_propagation_pct, 2),
            "duplicate_side_effects": self.duplicate_side_effects,
            "p95_latency_ms": round(self.p95_latency_ms, 3),
            "p99_latency_ms": round(self.p99_latency_ms, 3),
            "sla_within_budget": self.sla_within_budget,
        }


__all__ = [
    "CorrelationDirection",
    "CorrelationLane",
    "CorrelationRecord",
    "FileDropPort",
    "FileDropReceipt",
    "TraceCorrelationSummary",
]
