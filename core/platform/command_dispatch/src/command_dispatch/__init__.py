"""Root-1 industry-agnostic, Temporal-free bulk command dispatch primitives."""

from command_dispatch.batch_runner import (
    DEFAULT_MAX_COMMAND_CONCURRENCY,
    CommandBatchSummary,
    CommandItemOutcome,
    run_bounded_command_batch,
)
from command_dispatch.chunk_planner import (
    DEFAULT_TASK_QUEUE,
    EGRESS_QUEUE_PREFIX,
    UNBOUND_TARGET_BUCKET,
    VendorItemGroup,
    compute_wake_sleep_seconds,
    group_items_by_vendor,
    is_deadline_expired,
    resolve_egress_queue,
)
from command_dispatch.outbound import (
    AuditedOutboundOutcome,
    OutboundAuditMetadata,
    OutboundCallContextPort,
    OutboundCallFailure,
    execute_audited_outbound_call,
)

__all__ = [
    "DEFAULT_MAX_COMMAND_CONCURRENCY",
    "DEFAULT_TASK_QUEUE",
    "EGRESS_QUEUE_PREFIX",
    "UNBOUND_TARGET_BUCKET",
    "AuditedOutboundOutcome",
    "CommandBatchSummary",
    "CommandItemOutcome",
    "OutboundAuditMetadata",
    "OutboundCallContextPort",
    "OutboundCallFailure",
    "VendorItemGroup",
    "compute_wake_sleep_seconds",
    "execute_audited_outbound_call",
    "group_items_by_vendor",
    "is_deadline_expired",
    "resolve_egress_queue",
    "run_bounded_command_batch",
]
