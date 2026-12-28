"""Unit tests for GET /api/v1/connections/{connection_id}/entities/{entity_id}/events."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import RawEventAudit, RawEventAuditQueryPort, RawEventSourceScope, RawEventStatus
from connections import ConnectionEntityConfig, ConnectionProtocol, ConnectionSpec, SyncMode
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._connection_test_fakes import InMemoryConnectionRepo, InMemoryWebhookEndpointRepo
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _InMemoryRawEventQuery:
    def __init__(self, events: Sequence[RawEventAudit]) -> None:
        self._events = list(events)

    def _matches_scopes(self, ev: RawEventAudit, scopes: Sequence[RawEventSourceScope]) -> bool:
        for scope in scopes:
            if ev.source_system != scope.source_system.strip():
                continue
            if scope.event_type is None or scope.event_type == "*":
                return True
            if ev.event_type.lower() == scope.event_type.strip().lower():
                return True
        return False

    def _filtered(
        self,
        scopes: Sequence[RawEventSourceScope],
        *,
        status: RawEventStatus | None = None,
        trace_id_query: str | None = None,
    ) -> list[RawEventAudit]:
        clean_q = (trace_id_query or "").strip()
        out = [
            ev
            for ev in self._events
            if self._matches_scopes(ev, scopes)
            and (status is None or ev.status is status)
            and (not clean_q or ev.trace_id == clean_q)
        ]
        out.sort(key=lambda e: (e.received_at_utc, e.id), reverse=True)
        return out

    async def list_by_source_scopes(
        self,
        scopes: Sequence[RawEventSourceScope],
        *,
        status: RawEventStatus | None = None,
        trace_id_query: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[RawEventAudit, ...], int]:
        matched = self._filtered(scopes, status=status, trace_id_query=trace_id_query)
        return tuple(matched[offset : offset + limit]), len(matched)

    async def count_by_source_scopes(
        self,
        scopes: Sequence[RawEventSourceScope],
        *,
        status: RawEventStatus | None = None,
    ) -> int:
        return len(self._filtered(scopes, status=status))


def _build_client() -> tuple[TestClient, OidcTestHarness, ConnectionSpec, ConnectionEntityConfig]:
    oidc = OidcTestHarness()
    conn_repo = InMemoryConnectionRepo()
    wh_repo = InMemoryWebhookEndpointRepo()

    conn = ConnectionSpec.create(
        slug="sap-isu-rt",
        name="SAP IS-U Realtime",
        category="CIS_BILLING",
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.internal",
        now_utc=_NOW,
    ).unwrap()
    consumer_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumers",
        canonical_entity_type="CONSUMER",
        sync_mode=SyncMode.WEBHOOK,
        now_utc=_NOW,
    ).unwrap()
    meter_entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Meters",
        canonical_entity_type="METER_ASSET",
        sync_mode=SyncMode.WEBHOOK,
        now_utc=_NOW,
    ).unwrap()
    conn_repo.connections[conn.id] = conn
    conn_repo.entities[consumer_entity.id] = consumer_entity
    conn_repo.entities[meter_entity.id] = meter_entity

    # One multiplexed endpoint carrying Consumers DATA, Meters DATA, AND a COMMAND route
    endpoint = WebhookEndpoint.create(
        endpoint_slug="sap-isu-realtime-hook",
        name="SAP IS-U Webhook",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sap_hook_secret",
        bound_connection_id=conn.id,
        now_utc=_NOW,
    ).unwrap()
    r_consumer = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="consumer.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=consumer_entity.id,
        now_utc=_NOW,
    ).unwrap()
    r_meter = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="meter.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=meter_entity.id,
        now_utc=_NOW,
    ).unwrap()
    r_command = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="disconnect.requested",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        now_utc=_NOW,
    ).unwrap()
    wh_repo.endpoints[endpoint.id] = endpoint
    for route in (r_consumer, r_meter, r_command):
        wh_repo.routes[route.id] = route

    ev_ok = (
        RawEventAudit.received(
            source_system="sap-isu-realtime-hook",
            event_type="consumer.updated",
            payload_sha256="a" * 64,
            payload_bytes=96,
            trace_id="ig_trc_rt_ok",
            correlation_id="corr-1",
            http_status_code=202,
            request_payload_json={"account_number": "ACCT-100", "full_name": "Ada Lovelace"},
            received_at_utc=_NOW,
        )
        .unwrap()
        .mark_normalized(processed_at_utc=_NOW + timedelta(seconds=1))
        .unwrap()
    )
    ev_bad = (
        RawEventAudit.received(
            source_system="sap-isu-realtime-hook",
            event_type="consumer.updated",
            payload_sha256="b" * 64,
            payload_bytes=72,
            trace_id="ig_trc_rt_poison",
            correlation_id="corr-2",
            http_status_code=202,
            request_payload_json={"account_number": "ACCT-BAD", "full_name": ""},
            received_at_utc=_NOW + timedelta(seconds=2),
        )
        .unwrap()
        .mark_quarantined(
            reason_code="MISSING_CONSUMER_KEYS",
            processed_at_utc=_NOW + timedelta(seconds=3),
            http_status_code=422,
            response_payload_json={"error": "full_name required"},
        )
        .unwrap()
    )
    # Sibling entity & COMMAND events on the SAME multiplexed endpoint MUST NOT leak into Consumers
    ev_sibling_meter = (
        RawEventAudit.received(
            source_system="sap-isu-realtime-hook",
            event_type="meter.updated",
            payload_sha256="c" * 64,
            payload_bytes=50,
            trace_id="ig_trc_sibling_meter",
            correlation_id="corr-3",
            http_status_code=202,
            request_payload_json={"meter": "M-1"},
            received_at_utc=_NOW + timedelta(seconds=4),
        )
        .unwrap()
        .mark_quarantined(
            reason_code="BAD_METER",
            processed_at_utc=_NOW + timedelta(seconds=5),
            http_status_code=422,
        )
        .unwrap()
    )
    ev_command = RawEventAudit.received(
        source_system="sap-isu-realtime-hook",
        event_type="disconnect.requested",
        payload_sha256="d" * 64,
        payload_bytes=48,
        trace_id="ig_trc_cmd",
        correlation_id="corr-4",
        http_status_code=202,
        request_payload_json={"cmd": "disconnect"},
        received_at_utc=_NOW + timedelta(seconds=6),
    ).unwrap()

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            connection_repo=conn_repo,
            webhook_endpoint_repo=wh_repo,
            raw_event_query=cast(
                "RawEventAuditQueryPort",
                _InMemoryRawEventQuery([ev_ok, ev_bad, ev_sibling_meter, ev_command]),
            ),
        )
    )
    return TestClient(app), oidc, conn, consumer_entity


@pytest.mark.unit
def test_entity_inbound_events_isolates_multiplexed_routes_with_pii_masking() -> None:
    client, oidc, conn, entity = _build_client()
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    pii_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    resp = client.get(
        f"/api/v1/connections/{conn.id}/entities/{entity.id}/events",
        headers=viewer_headers,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total_count"] == 2
    assert body["quarantined_count"] == 1
    assert [item["trace_id"] for item in body["items"]] == ["ig_trc_rt_poison", "ig_trc_rt_ok"]
    assert body["items"][0]["request_payload_json"] is None

    pii_resp = client.get(
        f"/api/v1/connections/{conn.id}/entities/{entity.id}/events",
        params={"status": "QUARANTINED"},
        headers=pii_headers,
    )
    assert pii_resp.status_code == 200
    pii_body = pii_resp.json()
    assert pii_body["total_count"] == 1
    assert pii_body["quarantined_count"] == 1
    assert pii_body["items"][0]["quarantine_reason_code"] == "MISSING_CONSUMER_KEYS"
    assert pii_body["items"][0]["request_payload_json"]["account_number"] == "ACCT-BAD"

    # Exact trace_id lookup matches SQL adapter behavior 1:1
    search_resp = client.get(
        f"/api/v1/connections/{conn.id}/entities/{entity.id}/events",
        params={"q": "ig_trc_rt_ok"},
        headers=viewer_headers,
    )
    assert search_resp.status_code == 200
    assert search_resp.json()["total_count"] == 1
    assert search_resp.json()["items"][0]["trace_id"] == "ig_trc_rt_ok"
    assert search_resp.json()["quarantined_count"] == 1


@pytest.mark.unit
def test_entity_inbound_events_rejects_invalid_status_or_unknown_entity() -> None:
    client, oidc, conn, entity = _build_client()
    headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}

    bad_status = client.get(
        f"/api/v1/connections/{conn.id}/entities/{entity.id}/events",
        params={"status": "BOGUS"},
        headers=headers,
    )
    assert bad_status.status_code == 422

    missing = client.get(
        f"/api/v1/connections/{conn.id}/entities/ig_ent_missing/events",
        headers=headers,
    )
    assert missing.status_code == 404
