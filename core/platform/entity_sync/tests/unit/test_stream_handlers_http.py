"""Unit tests for EntitySync stream handlers, Kafka intent publisher, and HttpEntityOutboundAdapter."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit
from connections import (
    ConnectionRepositoryPort,
    ConnectionSpec,
    JsonBatchMessage,
    JsonMessagePublisherPort,
)
from entity_map.domain import GemOperation
from entity_map.testing import InMemoryEntitySyncRouteRepository, InMemoryGlobalEntityMapRepository
from entity_sync import (
    EntityInboundSyncProcessor,
    EntityOutboundSyncProcessor,
    EntitySyncErrorCode,
    EntitySyncInboundStreamHandler,
    EntitySyncOutboundIntent,
    EntitySyncOutboundStreamHandler,
    HttpEntityOutboundAdapter,
    KafkaEntitySyncIntentPublisher,
    build_syncable_entity_registry,
)
from http_client import HttpClientPort, HttpResponseSnapshot
from pubsub.domain import ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, JsonDict, Result, TransientError

from ._fakes import (
    InMemoryConnectionRepo,
    InMemoryDeliveryExecutor,
    InMemoryGenericEntityAdapter,
    InMemoryRawEventRepo,
    RawEventAuditRepositoryPort,
    RawEventStatus,
    RecordingIntentPublisher,
    RecordingOutboundAdapter,
)

_T0 = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


class _StubPublisher(JsonMessagePublisherPort):
    def __init__(self, *, fail: bool = False) -> None:
        self.batches: list[list[JsonBatchMessage]] = []
        self._fail = fail

    async def publish_json(
        self,
        *,
        topic: str,
        key: str | None,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str | None = None,
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        _ = (topic, key, payload_bytes, correlation_id, headers, event_type, connection)
        return Result.ok("msg-1")

    async def publish_json_batch(
        self,
        *,
        messages: Sequence[JsonBatchMessage],
        connection: ConnectionSpec | None = None,
    ) -> Result[tuple[str, ...], DomainError]:
        _ = connection
        self.batches.append(list(messages))
        if self._fail:
            return Result.fail(TransientError(code="KAFKA_DOWN", message="Broker down"))
        return Result.ok(tuple(f"m-{i}" for i in range(len(messages))))


class _FailingRawAuditRepo(InMemoryRawEventRepo):
    async def save_batch(
        self, events: Sequence[RawEventAudit]
    ) -> Result[tuple[RawEventAudit, ...], DomainError]:
        _ = events
        return Result.fail(TransientError(code="AUDIT_DB_DOWN", message="DB unavailable"))


class _StubHttpClient(HttpClientPort):
    def __init__(self, responses: list[Result[HttpResponseSnapshot, DomainError]]) -> None:
        self._responses = list(responses)
        self.requests: list[tuple[str, str, dict[str, str], JsonDict | None]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (content, content_factory, params)
        self.requests.append((method, url, dict(headers or {}), json_body))
        return self._responses.pop(0)


def _snap(status_code: int, body_bytes: bytes) -> HttpResponseSnapshot:
    return HttpResponseSnapshot(
        status_code=status_code,
        headers={},
        body_bytes=body_bytes,
        url="http://app-b.local/api/v1/widgets",
        attempts=1,
    )


def _msg(token: str, body: bytes) -> ReceivedMessage:
    return ReceivedMessage(
        topic="integrena.entity_sync.inbound",
        partition=0,
        offset=1,
        key="k",
        payload_bytes=body,
        headers={},
        timestamp_utc=_T0,
        message_id=f"msg-{token}",
        ack_token=token,
    )


def _sample_intent(
    *, op: GemOperation = GemOperation.CREATE, target_ext_id: str | None = None
) -> EntitySyncOutboundIntent:
    return EntitySyncOutboundIntent.create(
        route_id="ig_esr_1",
        group_id="ig_grp_1",
        entity_type="WIDGET",
        natural_key="W-100",
        operation=op,
        source_connection_id="conn_a",
        target_connection_id="conn_b",
        target_app_slug="app_b",
        target_external_entity="Widget",
        target_external_id=target_ext_id,
        canonical_fields={"widget_code": "W-100", "name": "Valve"},
        projected_hash="abc123",
        origin_trace_id="ig_trc_1",
        source_updated_at_utc=_T0,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_intent_publisher_serializes_batches_propagates_errors() -> None:
    pub = _StubPublisher()
    wrapper = KafkaEntitySyncIntentPublisher(publisher=pub)
    assert (await wrapper.publish_intents(())).unwrap() == 0
    assert (await wrapper.publish_intents((_sample_intent(),))).unwrap() == 1
    assert len(pub.batches) == 1
    headers = pub.batches[0][0].headers
    assert headers is not None
    assert headers["x-integrena-origin-trace-id"] == "ig_trc_1"

    failing = KafkaEntitySyncIntentPublisher(publisher=_StubPublisher(fail=True))
    assert (await failing.publish_intents((_sample_intent(),))).is_err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_stream_handler_rejects_malformed_quarantines_invalid_payloads() -> None:
    adapter = InMemoryGenericEntityAdapter()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=InMemoryGlobalEntityMapRepository(),
        route_repo=InMemoryEntitySyncRouteRepository(),
        intent_publisher=RecordingIntentPublisher(),
        clock=lambda: _T0,
    )
    raw_repo = InMemoryRawEventRepo()
    handler = EntitySyncInboundStreamHandler(
        inbound_processor=proc,
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        clock=lambda: _T0,
    )
    assert (await handler.handle_batch(())).default_verdict is ConsumerVerdict.ACK

    m1 = _msg("t1", b"{not-json")
    m2 = _msg("t2", b"[1, 2, 3]")
    m3 = _msg("t3", json.dumps({"app_slug": "app_a", "trace_id": "ig_trc_bad"}).encode())
    disp = await handler.handle_batch((m1, m2, m3))
    assert disp.verdict_for(m1) is ConsumerVerdict.REJECT
    assert disp.verdict_for(m2) is ConsumerVerdict.REJECT
    assert disp.verdict_for(m3) is ConsumerVerdict.REJECT
    assert len(raw_repo.events) == 3
    assert all(e.status is RawEventStatus.QUARANTINED for e in raw_repo.events)

    failing_handler = EntitySyncInboundStreamHandler(
        inbound_processor=proc,
        raw_event_repo=cast(RawEventAuditRepositoryPort, _FailingRawAuditRepo()),
        clock=lambda: _T0,
    )
    nacked = await failing_handler.handle_batch((_msg("t4", b"{bad"),))
    assert nacked.default_verdict is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbound_stream_handler_rejects_malformed_intents() -> None:
    adapter = InMemoryGenericEntityAdapter()
    outbound = EntityOutboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=InMemoryGlobalEntityMapRepository(),
        connection_repo=cast(ConnectionRepositoryPort, InMemoryConnectionRepo()),
        delivery_executor=InMemoryDeliveryExecutor(),
        http_adapter=RecordingOutboundAdapter(),
        clock=lambda: _T0,
    )
    handler = EntitySyncOutboundStreamHandler(outbound_processor=outbound)
    assert (await handler.handle_batch(())).default_verdict is ConsumerVerdict.ACK

    o1, o2, o3 = _msg("o1", b"bad-json"), _msg("o2", b"[]"), _msg("o3", b'{"route_id": ""}')
    disp = await handler.handle_batch((o1, o2, o3))
    assert disp.verdict_for(o1) is ConsumerVerdict.REJECT
    assert disp.verdict_for(o2) is ConsumerVerdict.REJECT
    assert disp.verdict_for(o3) is ConsumerVerdict.REJECT


@pytest.mark.unit
@pytest.mark.asyncio
async def test_http_outbound_adapter_handles_crud_verbs_plain_english_failures() -> None:
    client = _StubHttpClient(
        [
            Result.ok(_snap(201, b'{"external_id": "EXT-99"}')),
            Result.ok(_snap(200, b"[1, 2]")),
            Result.ok(_snap(204, b"")),
            Result.ok(_snap(401, b'{"error": "bad token"}')),
            Result.ok(_snap(503, b"down")),
            Result.ok(_snap(418, b"teapot")),
            Result.fail(TransientError(code="NET_TIMEOUT", message="timed out")),
        ]
    )
    http_adapter = HttpEntityOutboundAdapter(http_client=client)

    r_create = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="api/v1/widgets",
        intent=_sample_intent(op=GemOperation.CREATE),
        payload_fields={"widget_code": "W-100"},
        auth_headers={"Authorization": "Bearer secret"},
    )
    assert r_create.unwrap().external_id == "EXT-99"
    assert client.requests[0][0] == "POST"

    r_update = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="/api/v1/widgets",
        intent=_sample_intent(op=GemOperation.UPDATE, target_ext_id="EXT-99"),
        payload_fields={"widget_code": "W-100"},
        auth_headers=None,
    )
    assert r_update.unwrap().external_id == "EXT-99"
    assert client.requests[1][0] == "PATCH"

    r_del = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="/api/v1/widgets",
        intent=_sample_intent(op=GemOperation.DELETE, target_ext_id="EXT-99"),
        payload_fields={},
        auth_headers=None,
    )
    assert r_del.is_ok
    assert client.requests[2][0] == "DELETE"

    r_401 = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="/api/v1/widgets",
        intent=_sample_intent(),
        payload_fields={},
        auth_headers=None,
        app_display_name="App B",
    )
    assert r_401.unwrap_err().code == EntitySyncErrorCode.UPSTREAM_TARGET_AUTH_REJECTED.value

    r_503 = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="/api/v1/widgets",
        intent=_sample_intent(),
        payload_fields={},
        auth_headers=None,
    )
    assert r_503.unwrap_err().code == "UPSTREAM_HTTP_503"
    assert "temporarily unavailable" in r_503.unwrap_err().message

    r_418 = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="/api/v1/widgets",
        intent=_sample_intent(),
        payload_fields={},
        auth_headers=None,
    )
    assert r_418.unwrap_err().code == "UPSTREAM_HTTP_418"

    r_net = await http_adapter.dispatch_entity(
        base_url="http://app-b.local",
        endpoint_path="/api/v1/widgets",
        intent=_sample_intent(),
        payload_fields={},
        auth_headers=None,
    )
    assert r_net.unwrap_err().code == "NET_TIMEOUT"
