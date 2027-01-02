"""Unit tests for KafkaRawEventReplayDispatcher wire contracts and multi-tenant guards."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import cast

import pytest

from api.adapters.raw_event_replay_dispatcher import KafkaRawEventReplayDispatcher
from connections import ConnectionEntityConfig, ConnectionRepositoryPort, SyncMode
from pubsub import (
    KAFKA_PARENT_TRACE_ID_HEADER,
    KAFKA_REPLAY_ID_HEADER,
    KAFKA_TENANT_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    MessagePublisherPort,
    PublishReceipt,
    PubSubEnvelope,
)
from replay import RawEventReplayRequest, ReplayExecutionEngine
from seedwork import DomainError, NotFoundError, Result
from storage import ObjectStoragePort
from webhooks import (
    DataWebhookEnvelope,
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _RecordingPublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, PubSubEnvelope]] = []

    async def start(self) -> None:
        return None

    async def publish(
        self, destination_uri: str, envelope: PubSubEnvelope
    ) -> Result[PublishReceipt, DomainError]:
        self.published.append((destination_uri, envelope))
        topic = destination_uri.removeprefix("kafka://")
        return Result.ok(
            PublishReceipt(
                destination_uri=destination_uri,
                topic=topic,
                message_id=f"msg-{len(self.published)}",
                broker_ref=f"{topic}:0:{len(self.published)}",
                partition=0,
                offset=len(self.published),
            )
        )


class _FakeStorage:
    def __init__(self, blobs: dict[str, bytes]) -> None:
        self._blobs = blobs

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        if uri not in self._blobs:
            return Result.fail(NotFoundError(code="BRONZE_NOT_FOUND", message=f"Missing '{uri}'."))
        return Result.ok(self._blobs[uri])


class _FakeWebhookRepo:
    def __init__(self, endpoints: tuple[WebhookEndpoint, ...]) -> None:
        self._by_slug = {ep.endpoint_slug: ep for ep in endpoints}

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        return self._by_slug.get(endpoint_slug)


class _FakeConnRepo:
    def __init__(self, entities: tuple[ConnectionEntityConfig, ...]) -> None:
        self._entities = {e.id: e for e in entities}

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self._entities.get(entity_id)


def _webhook_fixture() -> tuple[WebhookEndpoint, ConnectionEntityConfig]:
    entity = ConnectionEntityConfig.create(
        connection_id="ig_conn_sap_1",
        source_entity_name="Consumers",
        canonical_entity_type="CONSUMER",
        sync_mode=SyncMode.WEBHOOK,
        now_utc=_NOW,
    ).unwrap()
    route = WebhookEventRoute(
        id="ig_whr_1",
        endpoint_id="ig_whe_1",
        event_pattern="consumer.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=entity.id,
        priority=10,
        is_active=True,
        created_at_utc=_NOW,
    )
    endpoint = WebhookEndpoint(
        id="ig_whe_1",
        endpoint_slug="sap_cis",
        name="SAP CIS Webhook",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        bound_connection_id="ig_conn_sap_1",
        is_active=True,
        event_routes=(route,),
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    )
    return (endpoint, entity)


@pytest.mark.unit
async def test_webhook_replay_emits_wire_valid_data_webhook_envelope() -> None:
    endpoint, entity = _webhook_fixture()
    pub = _RecordingPublisher()
    dispatcher = KafkaRawEventReplayDispatcher(
        publisher=cast(MessagePublisherPort, pub),
        object_storage=cast(ObjectStoragePort, _FakeStorage({})),
        webhook_endpoint_repo=cast(WebhookEndpointRepositoryPort, _FakeWebhookRepo((endpoint,))),
        connection_repo=cast(ConnectionRepositoryPort, _FakeConnRepo((entity,))),
        require_tenant_id=True,
        tenant_scope_resolver=lambda: ("tenant-alpha", "energy"),
        clock=lambda: _NOW,
    )
    res = await dispatcher.replay_raw_event(
        RawEventReplayRequest(
            raw_event_id="ig_evt_1",
            source_system="sap_cis",
            event_type="consumer.updated",
            new_trace_id="ig_trc_child",
            parent_trace_id="ig_trc_parent",
            actor="ops_admin",
            reason="Replay webhook",
            request_payload_json={"id": "C-100"},
            replay_id="ig_rpl_1",
        )
    )
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.execution_engine is ReplayExecutionEngine.KAFKA_STREAM
    dest, env = pub.published[0]
    assert dest == "kafka://integrena.webhooks.data.ingress.energy"
    hdrs = dict(env.headers)
    assert hdrs[KAFKA_TRACE_ID_HEADER] == "ig_trc_child"
    assert hdrs[KAFKA_PARENT_TRACE_ID_HEADER] == "ig_trc_parent"
    assert hdrs[KAFKA_REPLAY_ID_HEADER] == "ig_rpl_1"
    assert hdrs[KAFKA_TENANT_ID_HEADER] == "tenant-alpha"
    decoded = DataWebhookEnvelope.from_wire_bytes(env.payload_bytes).unwrap()
    assert decoded.connection_id == "ig_conn_sap_1"
    assert decoded.entity_id == entity.id
    assert decoded.external_dedup_key is None
    assert decoded.tenant_id == "tenant-alpha"


@pytest.mark.unit
async def test_stream_replay_unwraps_batch_events_onto_source_topic() -> None:
    pub = _RecordingPublisher()
    dispatcher = KafkaRawEventReplayDispatcher(
        publisher=cast(MessagePublisherPort, pub),
        object_storage=cast(ObjectStoragePort, _FakeStorage({})),
        require_tenant_id=True,
        clock=lambda: _NOW,
    )
    res = await dispatcher.replay_raw_event(
        RawEventReplayRequest(
            raw_event_id="ig_evt_outage_batch",
            source_system="hes_stream",
            event_type="stream:integrena.outages.realtime",
            new_trace_id="ig_trc_c2",
            parent_trace_id="ig_trc_p2",
            actor="ops_admin",
            reason="Replay outage batch",
            request_payload_json={
                "topic": "integrena.outages.realtime",
                "events": [{"meterSerial": "M-1"}, {"meterSerial": "M-2"}],
            },
            tenant_id="tenant-alpha",
        )
    )
    assert res.is_ok
    assert len(pub.published) == 2
    assert pub.published[0][0] == "kafka://integrena.outages.realtime"
    assert json.loads(pub.published[0][1].payload_bytes.decode("utf-8")) == {"meterSerial": "M-1"}


@pytest.mark.unit
async def test_raw_event_replay_dispatcher_fails_closed_on_security_or_route_errors() -> None:
    pub = _RecordingPublisher()
    dispatcher = KafkaRawEventReplayDispatcher(
        publisher=cast(MessagePublisherPort, pub),
        object_storage=cast(ObjectStoragePort, _FakeStorage({})),
        require_tenant_id=True,
        clock=lambda: _NOW,
    )
    no_tenant = await dispatcher.replay_raw_event(
        RawEventReplayRequest(
            raw_event_id="ig_evt_no_tenant",
            source_system="hes_stream",
            event_type="stream:integrena.outages.realtime",
            new_trace_id="ig_trc_1",
            parent_trace_id="ig_trc_0",
            actor="ops_admin",
            reason="Missing tenant",
            request_payload_json={"meterSerial": "M-1"},
        )
    )
    assert no_tenant.is_err
    assert no_tenant.unwrap_err().code == "MISSING_TENANT_CONTEXT"

    missing_blob = await dispatcher.replay_raw_event(
        RawEventReplayRequest(
            raw_event_id="ig_evt_missing_blob",
            source_system="hes_stream",
            event_type="stream:integrena.outages.realtime",
            new_trace_id="ig_trc_2",
            parent_trace_id="ig_trc_0",
            actor="ops_admin",
            reason="Missing bronze",
            bronze_uri="bronze/missing.json",
            tenant_id="tenant-alpha",
        )
    )
    assert missing_blob.is_err
    assert missing_blob.unwrap_err().code == "BRONZE_NOT_FOUND"

    unrouted = await dispatcher.replay_raw_event(
        RawEventReplayRequest(
            raw_event_id="ig_evt_unrouted",
            source_system="unknown_slug",
            event_type="unknown.event",
            new_trace_id="ig_trc_3",
            parent_trace_id="ig_trc_0",
            actor="ops_admin",
            reason="Unrouted",
            request_payload_json={"id": "x"},
            tenant_id="tenant-alpha",
        )
    )
    assert unrouted.is_err
    assert unrouted.unwrap_err().code == "RAW_EVENT_REPLAY_ROUTE_NOT_FOUND"
    assert pub.published == []
