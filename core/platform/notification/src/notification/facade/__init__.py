"""Business-only notify() facade with zero platform data leakage.

Solution code imports ``notify`` (and ``capture_notifications`` in unit tests) and passes
only business/error details. All platform concerns — Temporal dispatch, multi-tenant
scoping, task queues, deduplication keys, retry idempotency, correlation IDs, source
service tagging, deep-link resolution, and secret/platform-key scrubbing — are handled
invisibly inside Layer 1.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol
from urllib.parse import quote

import structlog

from notification.domain import (
    AlertCategory,
    NotificationSeverity,
    build_notification_idempotency_key,
)
from notification.facade._sanitize import (
    BusinessDetailValue,
    CapturedNotification,
    PreparedAlert,
    compute_internal_dedup_key,
    max_event_type_length,
    prepare_alert,
    resolve_deep_link,
)
from notification.ports import NotificationDispatchTriggerPort
from security import scrub_string_value
from seedwork import DomainError, generate_id

logger = structlog.get_logger(__name__)

_EMPTY_LINKS: Mapping[str, str] = MappingProxyType({})


@dataclass(frozen=True)
class NotificationExecutionContext:
    """Internal host-resolved execution metadata (never exposed to solution callers)."""

    source_service: str | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    workflow_id: str | None = None
    execution_seed: str | None = None
    in_deterministic_workflow: bool = False


class NotifyBackendPort(Protocol):
    """Layer-1 internal contract for executing a sanitized notification."""

    def resolve_execution_context(self) -> NotificationExecutionContext: ...

    async def emit(self, alert: PreparedAlert, exec_ctx: NotificationExecutionContext) -> None: ...


_ACTIVE_NOTIFY_BACKEND: ContextVar[NotifyBackendPort | None] = ContextVar(
    "integrena_active_notify_backend",
    default=None,
)


class _PlatformNotifyBackend:
    """Layer-1 internal dispatcher bridging notify() to the 3-stage Temporal engine."""

    def __init__(
        self,
        *,
        dispatcher: NotificationDispatchTriggerPort,
        default_source: str,
        context_resolver: Callable[[], NotificationExecutionContext] | None = None,
        link_templates: Mapping[str, str] | None = None,
    ) -> None:
        self._dispatcher = dispatcher
        self._default_source = default_source.strip() or "platform"
        self._resolve_context = context_resolver
        self._link_templates: Mapping[str, str] = (
            MappingProxyType(dict(link_templates)) if link_templates else _EMPTY_LINKS
        )

    def resolve_execution_context(self) -> NotificationExecutionContext:
        if self._resolve_context is None:
            return NotificationExecutionContext()
        return self._resolve_context()

    async def emit(self, alert: PreparedAlert, exec_ctx: NotificationExecutionContext) -> None:
        dedup_key = compute_internal_dedup_key(alert)
        seed_token = (exec_ctx.execution_seed or "").strip() or generate_id("ntf")
        idempotency_key = build_notification_idempotency_key(
            event_type=alert.event_type, dedup_key=dedup_key, seed_token=seed_token
        )
        source_service = (exec_ctx.source_service or "").strip() or self._default_source
        deep_link_path = resolve_deep_link(alert.event_type, alert.details, self._link_templates)
        if deep_link_path is None and exec_ctx.workflow_id:
            clean_wf_id = exec_ctx.workflow_id.strip()
            if clean_wf_id:
                deep_link_path = f"/workflows/{quote(clean_wf_id, safe='')}"
        res = await self._dispatcher.dispatch(
            event_type=alert.event_type,
            category=alert.category,
            severity=alert.severity,
            title=alert.title,
            summary=alert.message,
            dedup_key=dedup_key,
            idempotency_key=idempotency_key,
            source_service=source_service,
            trace_id=exec_ctx.trace_id,
            correlation_id=exec_ctx.correlation_id,
            deep_link_path=deep_link_path,
            payload=dict(alert.details),
        )
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "platform_notify_dispatch_failed",
                event_type=alert.event_type,
                severity=alert.severity.value,
                source_service=source_service,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )


class _CaptureNotifyBackend:
    """In-memory zero-mock test backend used by ``capture_notifications()``."""

    def __init__(self, sink: list[CapturedNotification]) -> None:
        self._sink = sink

    def resolve_execution_context(self) -> NotificationExecutionContext:
        return NotificationExecutionContext()

    async def emit(self, alert: PreparedAlert, exec_ctx: NotificationExecutionContext) -> None:
        _ = exec_ctx
        self._sink.append(
            CapturedNotification(
                event_type=alert.event_type,
                title=alert.title,
                message=alert.message,
                severity=alert.severity,
                category=alert.category,
                details=alert.details,
            )
        )


def create_platform_notify_backend(
    *,
    dispatcher: NotificationDispatchTriggerPort,
    default_source: str,
    context_resolver: Callable[[], NotificationExecutionContext] | None = None,
    link_templates: Mapping[str, str] | None = None,
) -> NotifyBackendPort:
    """Build an immutable, tenant-stateless Layer-1 notification backend for host binding."""
    return _PlatformNotifyBackend(
        dispatcher=dispatcher,
        default_source=default_source,
        context_resolver=context_resolver,
        link_templates=link_templates,
    )


@contextmanager
def bind_notify_backend(backend: NotifyBackendPort | None) -> Iterator[None]:
    """Bind a prebuilt notification backend strictly to the active ContextVar scope."""
    token = _ACTIVE_NOTIFY_BACKEND.set(backend)
    try:
        yield
    finally:
        _ACTIVE_NOTIFY_BACKEND.reset(token)


@contextmanager
def bind_platform_notifier(
    *,
    dispatcher: NotificationDispatchTriggerPort,
    default_source: str,
    context_resolver: Callable[[], NotificationExecutionContext] | None = None,
    link_templates: Mapping[str, str] | None = None,
) -> Iterator[None]:
    """Bind a Layer-1 notification backend strictly to the active ContextVar scope."""
    backend = create_platform_notify_backend(
        dispatcher=dispatcher,
        default_source=default_source,
        context_resolver=context_resolver,
        link_templates=link_templates,
    )
    with bind_notify_backend(backend):
        yield


@contextmanager
def capture_notifications() -> Iterator[list[CapturedNotification]]:
    """Capture sanitized business notifications in unit tests without mocks or fakes."""
    captured: list[CapturedNotification] = []
    with bind_notify_backend(_CaptureNotifyBackend(captured)):
        yield captured


async def notify(
    *,
    event_type: str,
    title: str,
    message: str,
    severity: NotificationSeverity = NotificationSeverity.WARNING,
    category: AlertCategory = AlertCategory.SYSTEM,
    error: DomainError | BaseException | None = None,
    details: Mapping[str, BusinessDetailValue] | None = None,
) -> None:
    """Emit a business or error notification with zero platform coupling or data leakage."""
    backend = _ACTIVE_NOTIFY_BACKEND.get()
    if backend is None:
        prepare_alert(
            event_type=event_type,
            title=title,
            message=message,
            severity=severity,
            category=category,
            error=error,
            details=details,
        )
        logger.error(
            "notification_backend_unconfigured",
            event_type=event_type.strip()[: max_event_type_length()],
            severity=severity.value,
        )
        return
    exec_ctx = backend.resolve_execution_context()
    if exec_ctx.in_deterministic_workflow:
        raise RuntimeError(
            "notify() cannot be called inside deterministic Temporal workflow code; "
            "call it from an activity or API handler instead."
        )
    alert = prepare_alert(
        event_type=event_type,
        title=title,
        message=message,
        severity=severity,
        category=category,
        error=error,
        details=details,
    )
    await backend.emit(alert, exec_ctx)


__all__ = [
    "BusinessDetailValue",
    "CapturedNotification",
    "NotificationExecutionContext",
    "NotifyBackendPort",
    "bind_notify_backend",
    "bind_platform_notifier",
    "capture_notifications",
    "create_platform_notify_backend",
    "notify",
]
