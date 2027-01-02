"""Co-located CQRS query for fail-closed audited recent webhook sample capture."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import (
    PlatformAuditAction,
    RawEventAudit,
    RawEventAuditQueryPort,
    RawEventSourceScope,
    RawEventStatus,
    append_operator_audit,
)
from connections import WebhookSampleMatchStatus
from http_api import require_aware_now, utc_now
from security import scrub_json_dict, scrub_string_value
from seedwork import (
    TRACE_ID_PREFIX,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)
from webhooks import WebhookEndpointRepositoryPort

MAX_RECENT_WEBHOOK_SAMPLES = 5
MAX_WEBHOOK_SAMPLE_PREVIEW_CHARS = 4096


@dataclass(frozen=True, slots=True)
class ListRecentWebhookSamplesQuery:
    """Bounded query for inspecting the most recent captured deliveries on a webhook endpoint."""

    endpoint_id: str
    limit: int = MAX_RECENT_WEBHOOK_SAMPLES


@dataclass(frozen=True, slots=True)
class WebhookRecentSampleDto:
    """PII-scrubbed recent inbound webhook delivery preview with route match status."""

    raw_event_id: str
    trace_id: str | None
    event_type: str
    match_status: WebhookSampleMatchStatus
    payload_bytes: int
    received_at_utc: datetime
    payload_preview: str


def _render_scrubbed_payload_preview(event: RawEventAudit) -> str:
    if event.request_payload_json is not None:
        scrubbed_obj = scrub_json_dict(event.request_payload_json)
        rendered = json.dumps(scrubbed_obj, ensure_ascii=False, sort_keys=True)
    elif event.bronze_uri is not None:
        rendered = f"[spilled to object storage: {event.bronze_uri}]"
    else:
        rendered = "{}"
    scrubbed_str = scrub_string_value(rendered)
    if len(scrubbed_str) > MAX_WEBHOOK_SAMPLE_PREVIEW_CHARS:
        return f"{scrubbed_str[:MAX_WEBHOOK_SAMPLE_PREVIEW_CHARS]}… [truncated]"
    return scrubbed_str


class ListRecentWebhookSamplesUseCase:
    """Return up to 5 recent scrubbed webhook samples with fail-closed audit-first PII guard."""

    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        raw_event_query: RawEventAuditQueryPort | None,
        ops_store: PlatformOpsStorePort | None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._endpoints = webhook_endpoint_repo
        self._raw_events = raw_event_query
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        query: ListRecentWebhookSamplesQuery,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[tuple[WebhookRecentSampleDto, ...], DomainError]:
        if (
            isinstance(query.limit, bool)
            or query.limit < 1
            or query.limit > MAX_RECENT_WEBHOOK_SAMPLES
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_SAMPLE_LIMIT",
                    message=f"limit must be between 1 and {MAX_RECENT_WEBHOOK_SAMPLES}.",
                    remediation_hint=f"Pass limit in [1, {MAX_RECENT_WEBHOOK_SAMPLES}].",
                )
            )
        if self._endpoints is None or self._raw_events is None:
            return Result.fail(
                TransientError(
                    code="WEBHOOK_SAMPLES_UNAVAILABLE",
                    message="Webhook sample capture store is not configured on this API runtime.",
                    remediation_hint="Wire webhook_endpoint_repo and raw_event_query on ApiRuntime.",
                )
            )
        endpoint = await self._endpoints.get_by_id(query.endpoint_id)
        if endpoint is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{query.endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )

        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        audit_trace_id = generate_id(TRACE_ID_PREFIX)
        audit_res = await append_operator_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_SAMPLE_INSPECTED,
            resource_type="webhook_endpoint",
            resource_id=endpoint.id,
            reason=f"Inspected up to {query.limit} recent scrubbed samples on webhook '{endpoint.endpoint_slug}'",
            metadata={
                **operator.audit_context_metadata(),
                "trace_id": audit_trace_id,
                "endpoint_slug": endpoint.endpoint_slug,
                "limit": str(query.limit),
            },
            now=now_res.unwrap(),
            failure_event="webhook_sample_audit_append_failed",
            unavailable_message=(
                "Audit log store is unavailable; refusing unaudited webhook sample inspection."
            ),
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        events, _total = await self._raw_events.list_by_source_scopes(
            [RawEventSourceScope(source_system=endpoint.endpoint_slug)],
            limit=query.limit,
            offset=0,
        )
        samples = tuple(
            WebhookRecentSampleDto(
                raw_event_id=ev.id,
                trace_id=ev.trace_id,
                event_type=ev.event_type,
                match_status=(
                    WebhookSampleMatchStatus.UNROUTED
                    if ev.status is RawEventStatus.REJECTED_UNMAPPED_ROUTE
                    else WebhookSampleMatchStatus.MATCHED
                ),
                payload_bytes=ev.payload_bytes,
                received_at_utc=ev.received_at_utc,
                payload_preview=_render_scrubbed_payload_preview(ev),
            )
            for ev in events
        )
        return Result.ok(samples)


__all__ = [
    "MAX_RECENT_WEBHOOK_SAMPLES",
    "ListRecentWebhookSamplesQuery",
    "ListRecentWebhookSamplesUseCase",
    "WebhookRecentSampleDto",
]
