"""Layer-1 worker host binding for the business-only notify() facade."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager

import structlog
from temporalio import activity, workflow
from temporalio.client import Client

from notification.facade import NotificationExecutionContext, bind_platform_notifier
from notification.temporal.trigger import TemporalNotificationDispatchTrigger
from seedwork import TRACE_ID_PREFIX, DomainError, Result, generate_id
from temporal import WorkflowTenantScopePort


def resolve_worker_notification_context(
    *,
    workflow_scope: WorkflowTenantScopePort | None = None,
) -> NotificationExecutionContext:
    """Derive internal execution metadata invisibly with tenant-free correlation IDs."""
    if workflow.in_workflow():
        return NotificationExecutionContext(in_deterministic_workflow=True)

    if activity.in_activity():
        info = activity.info()
        wf_type = (info.workflow_type or "").strip()
        source = wf_type.split(".", 1)[0].strip().lower() if "." in wf_type else "worker"
        raw_wf_id = (info.workflow_id or "").strip()
        act_id = (info.activity_id or "").strip()
        safe_wf_id: str | None = (
            (workflow_scope.strip_tenant_prefix(raw_wf_id) if workflow_scope else raw_wf_id)
            if raw_wf_id
            else None
        )
        seed = f"{raw_wf_id}:{act_id}" if raw_wf_id and act_id else (raw_wf_id or None)
        ctx_vars = structlog.contextvars.get_contextvars()
        raw_trace = ctx_vars.get("trace_id")
        trace_id = (
            raw_trace.strip()
            if isinstance(raw_trace, str) and raw_trace.strip()
            else generate_id(TRACE_ID_PREFIX)
        )
        raw_corr = ctx_vars.get("correlation_id")
        external_corr = raw_corr.strip() if isinstance(raw_corr, str) and raw_corr.strip() else None
        return NotificationExecutionContext(
            source_service=source or "worker",
            trace_id=trace_id,
            correlation_id=external_corr,
            workflow_id=safe_wf_id,
            execution_seed=seed,
        )

    ctx_vars = structlog.contextvars.get_contextvars()
    raw_trace = ctx_vars.get("trace_id")
    ctx_trace_id: str | None = (
        raw_trace.strip() if isinstance(raw_trace, str) and raw_trace.strip() else None
    )
    raw_corr = ctx_vars.get("correlation_id")
    corr = raw_corr.strip() if isinstance(raw_corr, str) and raw_corr.strip() else None
    return NotificationExecutionContext(
        source_service="worker",
        trace_id=ctx_trace_id,
        correlation_id=corr,
        execution_seed=ctx_trace_id or corr,
    )


def _make_worker_context_resolver(
    workflow_scope: WorkflowTenantScopePort | None,
) -> Callable[[], NotificationExecutionContext]:
    def _resolve() -> NotificationExecutionContext:
        return resolve_worker_notification_context(workflow_scope=workflow_scope)

    return _resolve


def bind_worker_notifier(
    *,
    temporal_client: Client,
    workflow_scope: WorkflowTenantScopePort | None = None,
    link_templates: Mapping[str, str] | None = None,
) -> AbstractContextManager[None]:
    """Bind the tenant-aware Temporal notification backend for a worker host lifetime."""

    async def _resolve_client() -> Result[Client, DomainError]:
        return Result.ok(temporal_client)

    trigger = TemporalNotificationDispatchTrigger(
        client_resolver=_resolve_client,
        workflow_scope=workflow_scope,
    )
    return bind_platform_notifier(
        dispatcher=trigger,
        default_source="worker",
        context_resolver=_make_worker_context_resolver(workflow_scope),
        link_templates=link_templates,
    )


__all__ = ["bind_worker_notifier", "resolve_worker_notification_context"]
