"""Industry-agnostic Step 1 -> Step 2 WorkflowLink lifecycle & expiry dispatch helpers.

Zero Temporal or SQLAlchemy imports: operates purely over ``WorkflowLinkRepositoryPort``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from correlation.expiry_contracts import ExpiredCorrelationHandlerFn
from correlation.links_domain import (
    WorkflowLink,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
from seedwork import DomainError, Result, TransientError


def format_scoped_correlation_key(scope: str, external_id: str) -> str | None:
    """Format a normalized ``{scope}:{external_id}`` correlation key, or None if either is blank."""
    clean_scope = scope.strip().lower()
    clean_ext = external_id.strip()
    if not clean_scope or not clean_ext:
        return None
    return f"{clean_scope}:{clean_ext}"


def parse_scoped_correlation_key(correlation_key: str) -> tuple[str, str] | None:
    """Parse a ``{scope}:{external_id}`` correlation key into ``(normalized_scope, external_id)``."""
    if ":" not in correlation_key:
        return None
    scope, external_id = correlation_key.split(":", 1)
    clean_scope = scope.strip().lower()
    clean_ext = external_id.strip()
    if not clean_scope or not clean_ext:
        return None
    return (clean_scope, clean_ext)


@dataclass(frozen=True, slots=True)
class AsyncLinkSpec:
    """Industry-agnostic specification for one outbound Step-1 -> Step-2 WAITING WorkflowLink."""

    correlation_key: str
    secondary_key: str | None = None
    item_label: str | None = None
    waiting_on_label: str | None = None
    connection_id: str | None = None
    vendor: str | None = None


@dataclass(frozen=True, slots=True)
class Step2BindOutcome:
    """Outcome of atomically binding an inbound Step-2 workflow to its parent WorkflowLink."""

    status: WorkflowLinkBindStatus
    link: WorkflowLink | None = None
    suppressed: bool = False


async def register_waiting_links(
    repo: WorkflowLinkRepositoryPort | None,
    *,
    module_name: str,
    parent_workflow_id: str,
    parent_workflow_type: str,
    child_workflow_type: str,
    specs: Sequence[AsyncLinkSpec],
    now_utc: datetime,
    root_workflow_id: str | None = None,
    root_trace_id: str | None = None,
    expires_at_utc: datetime | None = None,
    sla_timeout_seconds: int | None = None,
    fail_if_unwired: bool = False,
) -> Result[int, DomainError]:
    """Build and idempotently register 1..N WAITING async-response WorkflowLinks."""
    if not specs:
        return Result.ok(0)
    if repo is None:
        if fail_if_unwired:
            return Result.fail(
                TransientError(
                    code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                    message="workflow_link_repo is required to register outbound correlation links.",
                    remediation_hint="Verify workflow_link_repo is wired on worker RuntimeContext.",
                )
            )
        return Result.ok(0)

    resolved_expiry = expires_at_utc
    if resolved_expiry is None and sla_timeout_seconds is not None:
        resolved_expiry = now_utc + timedelta(seconds=sla_timeout_seconds)

    links = tuple(
        WorkflowLink.create(
            module_name=module_name,
            root_workflow_id=root_workflow_id or parent_workflow_id,
            parent_workflow_id=parent_workflow_id,
            parent_workflow_type=parent_workflow_type,
            child_workflow_type=child_workflow_type,
            link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
            status=WorkflowLinkStatus.WAITING,
            correlation_key=spec.correlation_key,
            secondary_key=spec.secondary_key,
            item_label=spec.item_label,
            waiting_on_label=spec.waiting_on_label,
            root_trace_id=root_trace_id,
            connection_id=spec.connection_id,
            vendor=spec.vendor,
            expires_at_utc=resolved_expiry,
            clock=lambda: now_utc,
        )
        for spec in specs
    )
    return await repo.register_links(links)


async def bind_step2_link(
    repo: WorkflowLinkRepositoryPort | None,
    *,
    module_name: str,
    correlation_key: str,
    child_workflow_id: str,
    child_workflow_type: str,
    now_utc: datetime,
    child_trace_id: str | None = None,
    connection_id: str | None = None,
    vendor: str | None = None,
) -> Result[Step2BindOutcome, DomainError]:
    """Atomically bind a Step-2 workflow to its Step-1 link and audit late responses."""
    if repo is None:
        return Result.ok(Step2BindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND))

    bind_res = await repo.bind_child_by_correlation_key(
        module_name=module_name,
        correlation_key=correlation_key,
        child_workflow_id=child_workflow_id,
        child_workflow_type=child_workflow_type,
        child_trace_id=child_trace_id,
        connection_id=connection_id,
        vendor=vendor,
        now_utc=now_utc,
    )
    if bind_res.is_err:
        return Result.fail(bind_res.unwrap_err())

    outcome = bind_res.unwrap()
    if outcome.status in (
        WorkflowLinkBindStatus.ALREADY_EXPIRED,
        WorkflowLinkBindStatus.DUPLICATE_RESPONSE,
    ):
        if outcome.status is WorkflowLinkBindStatus.ALREADY_EXPIRED and outcome.link is not None:
            late_res = await repo.record_late_response_link(
                parent_link=outcome.link,
                child_workflow_id=child_workflow_id,
                child_workflow_type=child_workflow_type,
                child_trace_id=child_trace_id,
                now_utc=now_utc,
            )
            if late_res.is_err:
                return Result.fail(late_res.unwrap_err())
        return Result.ok(
            Step2BindOutcome(status=outcome.status, link=outcome.link, suppressed=True)
        )

    return Result.ok(Step2BindOutcome(status=outcome.status, link=outcome.link, suppressed=False))


async def complete_step2_link(
    repo: WorkflowLinkRepositoryPort | None,
    *,
    child_workflow_id: str,
    succeeded: bool,
    completed_at_utc: datetime,
) -> Result[int, DomainError]:
    """Mark a Step-2 WorkflowLink terminal (COMPLETED or FAILED)."""
    if repo is None:
        return Result.ok(0)
    status = WorkflowLinkStatus.COMPLETED if succeeded else WorkflowLinkStatus.FAILED
    return await repo.mark_link_terminal(
        child_workflow_id=child_workflow_id,
        status=status,
        completed_at_utc=completed_at_utc,
    )


async def dispatch_expired_links_by_workflow_type(
    *,
    links: Sequence[WorkflowLink],
    now_utc: datetime,
    handlers_by_child_workflow_type: Mapping[str, ExpiredCorrelationHandlerFn],
) -> int:
    """Partition overdue WorkflowLinks by ``child_workflow_type`` and invoke registered handlers.

    Preserves grouped batches when multiple workflow types share the same handler callable.
    """
    if not links or not handlers_by_child_workflow_type:
        return 0

    grouped_by_handler_id: dict[int, tuple[ExpiredCorrelationHandlerFn, list[WorkflowLink]]] = {}
    handler_order: list[int] = []
    for link in links:
        wf_type = link.child_workflow_type
        if not wf_type:
            continue
        handler = handlers_by_child_workflow_type.get(wf_type)
        if handler is None:
            continue
        key = id(handler)
        if key not in grouped_by_handler_id:
            grouped_by_handler_id[key] = (handler, [])
            handler_order.append(key)
        grouped_by_handler_id[key][1].append(link)

    handled = 0
    for key in handler_order:
        handler, batch = grouped_by_handler_id[key]
        if batch:
            handled += await handler(tuple(batch), now_utc)
    return handled


__all__ = [
    "AsyncLinkSpec",
    "Step2BindOutcome",
    "bind_step2_link",
    "complete_step2_link",
    "dispatch_expired_links_by_workflow_type",
    "format_scoped_correlation_key",
    "parse_scoped_correlation_key",
    "register_waiting_links",
]
