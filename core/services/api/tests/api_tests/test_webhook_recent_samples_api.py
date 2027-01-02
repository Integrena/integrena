"""Layer-3 API contract tests for audited recent webhook sample capture."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
    RawEventSourceScope,
    RawEventStatus,
)
from seedwork import DomainError, Result, TransientError
from webhooks import VerificationStrategy, WebhookEndpoint

from ._connection_test_fakes import InMemoryWebhookEndpointRepo
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness

_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


class _FakeRawEventQuery:
    def __init__(self, events: Sequence[RawEventAudit]) -> None:
        self._events = tuple(events)
        self.read_calls = 0

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((e for e in self._events if e.id == event_id), None)

    async def list_by_ids(self, event_ids: Sequence[str]) -> tuple[RawEventAudit, ...]:
        return tuple(e for e in self._events if e.id in event_ids)

    async def get_by_trace_id(self, trace_id: str) -> RawEventAudit | None:
        return next((e for e in self._events if e.trace_id == trace_id), None)

    async def get_by_correlation_id(self, correlation_id: str) -> RawEventAudit | None:
        return next((e for e in self._events if e.correlation_id == correlation_id), None)

    async def list_by_source_scopes(
        self,
        scopes: Sequence[RawEventSourceScope],
        *,
        status: RawEventStatus | None = None,
        trace_id_query: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[RawEventAudit, ...], int]:
        _ = (status, trace_id_query)
        self.read_calls += 1
        allowed = {s.source_system for s in scopes}
        matched = [e for e in self._events if e.source_system in allowed]
        return tuple(matched[offset : offset + limit]), len(matched)

    async def count_by_source_scopes(
        self, scopes: Sequence[RawEventSourceScope], *, status: RawEventStatus | None = None
    ) -> int:
        _ = (scopes, status)
        return len(self._events)

    async def list_for_replay_filter(
        self, **_kwargs: object
    ) -> tuple[tuple[RawEventAudit, ...], int]:
        return self._events, len(self._events)


class _FailingAuditOpsStore(InMemoryPlatformOpsStore):
    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        _ = entry
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_DOWN",
                message="Audit log store unavailable",
                remediation_hint="Retry when PostgreSQL recovers.",
            )
        )


@pytest.mark.unit
def test_webhook_recent_samples_enforces_audit_first_scrubbing() -> None:
    oidc = OidcTestHarness()
    wh_repo = InMemoryWebhookEndpointRepo()
    ep = WebhookEndpoint.create(
        endpoint_slug="sap-push",
        name="SAP Push",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sap_hmac_secret",
        now_utc=_NOW,
    ).unwrap()
    wh_repo.endpoints[ep.id] = ep

    matched_ev = RawEventAudit.received(
        source_system="sap-push",
        event_type="service_order.updated",
        payload_sha256="a" * 64,
        payload_bytes=64,
        trace_id="ig_trc_sample_1",
        request_payload_json={"token": "secret-tok-123", "order_id": "SO-9"},
        received_at_utc=_NOW,
    ).unwrap()
    unrouted_ev = (
        RawEventAudit.received(
            source_system="sap-push",
            event_type="unknown.event",
            payload_sha256="b" * 64,
            payload_bytes=32,
            trace_id="ig_trc_sample_2",
            request_payload_json={"ping": True},
            received_at_utc=_NOW,
        )
        .unwrap()
        .mark_rejected_unmapped_route(processed_at_utc=_NOW)
        .unwrap()
    )
    raw_query = _FakeRawEventQuery((matched_ev, unrouted_ev))
    ops_store = InMemoryPlatformOpsStore()

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            webhook_endpoint_repo=wh_repo,
            raw_event_query=raw_query,
        )
    )
    client = TestClient(app)
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    assert (
        client.get(
            f"/api/v1/webhook-endpoints/{ep.id}/recent-samples", headers=viewer_headers
        ).status_code
        == 403
    )

    resp = client.get(f"/api/v1/webhook-endpoints/{ep.id}/recent-samples", headers=op_headers)
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert len(items) == 2
    assert items[0]["match_status"] == "MATCHED"
    assert items[0]["trace_id"] == "ig_trc_sample_1"
    assert "secret-tok-123" not in items[0]["payload_preview"]
    assert items[1]["match_status"] == "UNROUTED"
    assert any(
        a.action == PlatformAuditAction.WEBHOOK_SAMPLE_INSPECTED.value
        for a in ops_store.audit_entries
    )

    blocked_query = _FakeRawEventQuery((matched_ev,))
    fail_app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=_FailingAuditOpsStore(),
            webhook_endpoint_repo=wh_repo,
            raw_event_query=blocked_query,
        )
    )
    assert (
        TestClient(fail_app)
        .get(f"/api/v1/webhook-endpoints/{ep.id}/recent-samples", headers=op_headers)
        .status_code
        == 503
    )
    assert blocked_query.read_calls == 0
