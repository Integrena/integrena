"""Universal 3-checkpoint surgical replay enums."""

from __future__ import annotations

from enum import StrEnum

from seedwork import ReplayKind


class ReplayStage(StrEnum):
    """Universal 3-checkpoint surgical replay entrypoints across all data-flow categories."""

    INGRESS = "INGRESS"
    QUARANTINE = "QUARANTINE"
    EGRESS = "EGRESS"


class ReplayTargetType(StrEnum):
    """Scope of a surgical or filtered bulk replay operation."""

    BATCH = "BATCH"
    SLICE = "SLICE"
    METER = "METER"
    RECORD = "RECORD"
    RAW_EVENT = "RAW_EVENT"
    BULK_FILTER = "BULK_FILTER"


class ReplayStatus(StrEnum):
    """Execution status of a replay operation."""

    INITIATED = "INITIATED"
    IN_FLIGHT = "IN_FLIGHT"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class ReplayExecutionEngine(StrEnum):
    """Execution runtime carrying out a universal replay dispatch."""

    KAFKA_STREAM = "KAFKA_STREAM"
    TEMPORAL_WORKFLOW = "TEMPORAL_WORKFLOW"


__all__ = [
    "ReplayExecutionEngine",
    "ReplayKind",
    "ReplayStage",
    "ReplayStatus",
    "ReplayTargetType",
]
