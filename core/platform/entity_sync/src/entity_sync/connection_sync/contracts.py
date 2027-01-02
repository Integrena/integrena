"""Deterministic Temporal contracts for platform Connection Entity Sync workflows."""

from __future__ import annotations

from dataclasses import dataclass

DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION = 250


@dataclass(frozen=True)
class ConnectionEntitySyncInput:
    """Workflow input for ``platform.ConnectionEntitySyncWorkflow`` (manual & scheduled pull)."""

    connection_id: str
    connection_entity_id: str
    trigger_type: str
    correlation_id: str
    sync_run_id: str | None = None
    sync_strategy: str | None = None
    trace_id: str | None = None
    cursor: str | None = None
    prior_records_fetched: int = 0
    prior_records_synced: int = 0
    prior_records_failed: int = 0
    prior_first_error: str | None = None
    chunks_executed: int = 0
    is_continuation: bool = False
    egress_task_queue: str | None = None
    max_chunks_per_generation: int = DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION

    def __post_init__(self) -> None:
        if isinstance(self.max_chunks_per_generation, bool) or self.max_chunks_per_generation < 1:
            raise ValueError("max_chunks_per_generation must be an int >= 1.")
        for field_name, val in (
            ("chunks_executed", self.chunks_executed),
            ("prior_records_fetched", self.prior_records_fetched),
            ("prior_records_synced", self.prior_records_synced),
            ("prior_records_failed", self.prior_records_failed),
        ):
            if isinstance(val, bool) or val < 0:
                raise ValueError(f"{field_name} must be an int >= 0.")


@dataclass(frozen=True)
class ConnectionEntitySyncOutcomeDto:
    """Structured workflow outcome recorded for a single Connection Entity Sync execution."""

    sync_run_id: str
    connection_id: str
    connection_entity_id: str
    status: str
    records_fetched: int
    records_synced: int
    records_failed: int
    next_cursor: str | None = None
    error_detail: str | None = None
    trace_id: str | None = None
    has_more: bool = False


__all__ = [
    "DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION",
    "ConnectionEntitySyncInput",
    "ConnectionEntitySyncOutcomeDto",
]
