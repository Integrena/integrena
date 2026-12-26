"""Unit tests for worker notification execution context trace_id vs correlation_id separation."""

from __future__ import annotations

import pytest
import structlog

from worker.notify_binding import resolve_worker_notification_context


@pytest.mark.unit
def test_worker_notification_context_propagates_trace_id_separately() -> None:
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(trace_id="ig_trc_ctx_001")
    try:
        ctx = resolve_worker_notification_context()
    finally:
        structlog.contextvars.clear_contextvars()

    assert ctx.source_service == "worker"
    assert ctx.trace_id == "ig_trc_ctx_001"
    assert ctx.correlation_id is None
    assert ctx.execution_seed == "ig_trc_ctx_001"


@pytest.mark.unit
def test_worker_notification_context_preserves_external_correlation_id() -> None:
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(
        trace_id="ig_trc_ctx_002",
        correlation_id="ext-partner-77",
    )
    try:
        ctx = resolve_worker_notification_context()
    finally:
        structlog.contextvars.clear_contextvars()

    assert ctx.trace_id == "ig_trc_ctx_002"
    assert ctx.correlation_id == "ext-partner-77"
    assert ctx.execution_seed == "ig_trc_ctx_002"
