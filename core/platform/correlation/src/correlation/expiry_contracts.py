"""Pure, Temporal-free contracts for Platform Correlation Expiry Sweeper."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

from correlation.links_domain import WorkflowLink

WORKFLOW_CORRELATION_EXPIRY_SWEEP = "platform.CorrelationExpirySweepWorkflow"
ACTIVITY_SWEEP_EXPIRED_CORRELATIONS = "platform.correlation.sweep_expired_links"
CORRELATION_EXPIRY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "correlation.expiry_contracts",
    "correlation.links_domain",
)


@dataclass(frozen=True, slots=True)
class CorrelationExpirySweepInput:
    """Parameters for one correlation expiry sweep pass."""

    module_name: str | None = None
    limit: int = 500


@dataclass(frozen=True, slots=True)
class CorrelationExpirySweepOutcome:
    """Summary returned by one CorrelationExpirySweeper pass."""

    claimed_count: int
    handled_count: int


ExpiredCorrelationHandlerFn = Callable[[Sequence[WorkflowLink], datetime], Awaitable[int]]
ExpiredCorrelationHandlerRegistry = Mapping[str, ExpiredCorrelationHandlerFn]

__all__ = [
    "ACTIVITY_SWEEP_EXPIRED_CORRELATIONS",
    "CORRELATION_EXPIRY_PASSTHROUGH_MODULES",
    "WORKFLOW_CORRELATION_EXPIRY_SWEEP",
    "CorrelationExpirySweepInput",
    "CorrelationExpirySweepOutcome",
    "ExpiredCorrelationHandlerFn",
    "ExpiredCorrelationHandlerRegistry",
]
