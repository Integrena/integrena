"""SRP unit tests for START_WORKFLOW webhook trace_id <-> workflow_id persistence."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from seedwork import DomainError, Result, TransientError
from strace import TraceEvent, TraceEventType, TraceLineageItemDTO, TraceRepositoryPort, TraceStatus
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._connection_test_fakes import (
    FakeSecretProvider,
    InMemoryRawEventRepo,
    InMemoryWebhookEndpointRepo,
)
from ._ingress_test_fakes import FakeIngressDispatcher, sign_hmac


class _InMemoryTraceRepo(TraceRepositoryPort):
    def __init__(self, *, fail_save: bool = False) -> None:
        self.events: list[TraceEvent] = []
        self._fail_save = fail_save

    async def list_trace_events(self, trace_id: str) -> list[TraceEvent]:
        return [e for e in self.events if e.trace_id == trace_id]

    async def list_trace_events_by_trace_ids(
        self, trace_ids: Sequence[str]
    ) -> dict[str, list[TraceEvent]]:
        return {tid: [e for e in self.events if e.trace_id == tid] for tid in trace_ids}

    async def save_trace_event(self, event: TraceEvent) -> Result[None, DomainError]:
        if self._fail_save:
            return Result.fail(
                TransientError(
                    code="TRACE_STORE_DOWN",
                    message="Simulated trace store outage.",
                )
            )
        self.events.append(event)
        return Result.ok(None)

    async def save_all_trace_events(self, events: Sequence[TraceEvent]) -> None:
        self.events.extend(events)

    async def resolve_root_trace_id(self, trace_id: str) -> str:
        return trace_id

    async def get_trace_lineage(self, trace_id: str) -> list[TraceLineageItemDTO]:
        _ = trace_id
        return []

    async def find_traces_by_correlation_id(
        self, correlation_id: str, *, limit: int = 50
    ) -> list[TraceLineageItemDTO]:
        _ = (correlation_id, limit)
        return []

    async def list_recent_traces(
        self,
        *,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        limit: int = 50,
    ) -> list[TraceLineageItemDTO]:
        _ = (status, min_replay_count, limit)
        return []


async def _seed_command_endpoint(
    wh_repo: InMemoryWebhookEndpointRepo,
) -> tuple[WebhookEndpoint, str]:
    endpoint = WebhookEndpoint.create(
        endpoint_slug="erp-commands",
        name="ERP Command Webhook",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="erp_hmac_secret",
    ).unwrap()
    await wh_repo.save_endpoint(endpoint)
    await wh_repo.save_route(
        WebhookEventRoute.create(
            endpoint_id=endpoint.id,
            event_pattern="order.cancel",
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
            target_ref="orders.CancelOrderWorkflow",
            priority=10,
        ).unwrap()
    )
    return endpoint, "top-secret-erp"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_start_workflow_webhook_records_trace_event_for_workflow_id() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    trace_repo = _InMemoryTraceRepo()
    dispatcher = FakeIngressDispatcher()
    _, secret = await _seed_command_endpoint(wh_repo)
    secrets = FakeSecretProvider({"erp_hmac_secret": secret})

    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    body = json.dumps({"external_batch_id": "BATCH-001", "items": [{"id": "O-1"}]}).encode()
    ts = int(now.timestamp())

    res = await ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=raw_repo,
        trace_repo=trace_repo,
        ingress_dispatcher=dispatcher,
        secret_provider=secrets,
        allowed_command_workflows=frozenset({"orders.CancelOrderWorkflow"}),
        clock=lambda: now,
    ).execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="erp-commands",
            raw_body=body,
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "order.cancel",
                "X-Integrena-Timestamp": str(ts),
                "X-Integrena-Signature": sign_hmac(secret, body, ts),
            },
            query_params={},
        )
    )

    assert res.is_ok
    dto = res.unwrap()
    assert dto.workflow_id is not None and dto.workflow_id.startswith("cmd:erp-commands:")
    assert len(trace_repo.events) == 1
    ev = trace_repo.events[0]
    assert ev.trace_id == dto.trace_id
    assert ev.correlation_id == dto.workflow_id
    assert ev.event_type == TraceEventType.STARTED.value
    assert ev.actor == "erp-commands"
    assert ev.metadata is not None
    assert ev.metadata["workflow_id"] == dto.workflow_id
    assert ev.metadata["raw_event_id"] == dto.raw_event_id
    assert dto.raw_event_id is not None
    saved_raw = await raw_repo.get_by_id(dto.raw_event_id)
    assert saved_raw is not None
    assert saved_raw.http_status_code == 202
    assert saved_raw.response_payload_json is not None
    assert saved_raw.response_payload_json["workflow_id"] == dto.workflow_id
    assert saved_raw.response_payload_json["trace_id"] == dto.trace_id


@pytest.mark.unit
@pytest.mark.asyncio
async def test_start_workflow_webhook_still_accepts_when_trace_link_save_fails() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    trace_repo = _InMemoryTraceRepo(fail_save=True)
    dispatcher = FakeIngressDispatcher()
    _, secret = await _seed_command_endpoint(wh_repo)
    secrets = FakeSecretProvider({"erp_hmac_secret": secret})

    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    body = json.dumps({"external_batch_id": "BATCH-002"}).encode()
    ts = int(now.timestamp())

    res = await ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=raw_repo,
        trace_repo=trace_repo,
        ingress_dispatcher=dispatcher,
        secret_provider=secrets,
        allowed_command_workflows=frozenset({"orders.CancelOrderWorkflow"}),
        clock=lambda: now,
    ).execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="erp-commands",
            raw_body=body,
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "order.cancel",
                "X-Integrena-Timestamp": str(ts),
                "X-Integrena-Signature": sign_hmac(secret, body, ts),
            },
            query_params={},
        )
    )

    assert res.is_ok
    assert len(dispatcher.started) == 1
