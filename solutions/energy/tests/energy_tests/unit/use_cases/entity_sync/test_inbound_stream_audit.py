"""Unit tests for Flow-4 Entity Sync inbound RawEventAudit & plain-English outbound errors."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from energy.domain.models import EnergyEntity
from energy.use_cases.entity_sync.contracts import EntitySyncErrorCode, EntitySyncOutboundIntent
from energy.use_cases.entity_sync.inbound_processor import ConsumerInboundSyncProcessor
from energy.use_cases.entity_sync.outbound_adapters import HttpConsumerOutboundAdapter
from energy.use_cases.entity_sync.wiring import EntitySyncInboundStreamHandler
from entity_map import GemOperation
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from http_client import HttpClientPort, HttpResponseSnapshot
from pubsub.domain import ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, Result

from ....in_memory_consumer_repo import InMemoryConsumerRepo
from ._fakes import RecordingIntentPublisher

_NOW = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)


@dataclass
class _FakeRawEventRepo:
    saved: list[RawEventAudit] = field(default_factory=list)

    async def save_batch(self, events: list[RawEventAudit]) -> Result[int, DomainError]:
        self.saved.extend(events)
        return Result.ok(len(events))


class _FakeHttpClient:
    def __init__(self, status_code: int, body: bytes = b'{"error": "maintenance"}') -> None:
        self._status = status_code
        self._body = body

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: object | None = None,
        **kwargs: object,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (method, headers, json_body, kwargs)
        return Result.ok(
            HttpResponseSnapshot(
                status_code=self._status,
                body_bytes=self._body,
                headers={},
                url=url,
                attempts=1,
            )
        )


@pytest.mark.asyncio
async def test_inbound_stream_persists_raw_event_audits() -> None:
    raw_repo = _FakeRawEventRepo()
    processor = ConsumerInboundSyncProcessor(
        consumer_repo=InMemoryConsumerRepo(),
        gem_repo=InMemoryGlobalEntityMapRepository(),
        route_repo=InMemoryEntitySyncRouteRepository(),
        intent_publisher=RecordingIntentPublisher(),
        clock=lambda: _NOW,
    )
    handler = EntitySyncInboundStreamHandler(
        inbound_processor=processor,
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        clock=lambda: _NOW,
    )
    valid_payload = json.dumps(
        {
            "connection_id": "ig_con_sap",
            "app_slug": "sap_isu",
            "external_entity": "Consumer",
            "external_id": "SAP-BP-101",
            "operation": "CREATE",
            "account_number": "CA-100234",
            "payload": {"full_name": "Ramesh Kumar"},
            "trace_id": "ig_trc_valid_1",
            "source_updated_at_utc": _NOW.isoformat(),
            "is_primary": True,
        }
    ).encode("utf-8")
    msgs = [
        ReceivedMessage(
            topic="integrena.entity_sync.inbound",
            partition=0,
            offset=1,
            key="CA-100234",
            payload_bytes=valid_payload,
            headers={},
            timestamp_utc=_NOW,
            message_id="msg-1",
            ack_token="ack-1",
        ),
        ReceivedMessage(
            topic="integrena.entity_sync.inbound",
            partition=0,
            offset=2,
            key="bad",
            payload_bytes=b"{not-json",
            headers={},
            timestamp_utc=_NOW,
            message_id="msg-2",
            ack_token="ack-2",
        ),
    ]

    disp = await handler.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.REJECT
    assert len(raw_repo.saved) == 2
    assert raw_repo.saved[0].status is RawEventStatus.NORMALIZED
    assert raw_repo.saved[0].trace_id == "ig_trc_valid_1"
    assert raw_repo.saved[1].status is RawEventStatus.QUARANTINED
    assert raw_repo.saved[1].quarantine_reason_code == EntitySyncErrorCode.INVALID_INBOUND_COMMAND
    assert "not valid JSON" in (raw_repo.saved[1].remediation_hint or "")


@pytest.mark.asyncio
async def test_outbound_adapter_returns_plain_english_jargon_free_failure() -> None:
    adapter = HttpConsumerOutboundAdapter(
        app_slug="oms",
        endpoint_path="/api/v1/customers",
        http_client=cast(HttpClientPort, _FakeHttpClient(503)),
    )
    intent = EntitySyncOutboundIntent.create(
        route_id="ig_rte_1",
        group_id="ig_grp_1",
        entity_type=EnergyEntity.CONSUMER.value,
        operation=GemOperation.CREATE,
        source_connection_id="ig_con_sap",
        target_connection_id="ig_con_oms",
        target_app_slug="oms",
        target_external_entity="Customer",
        target_external_id=None,
        canonical_fields={"account_number": "CA-100234", "full_name": "Ramesh Kumar"},
        projected_hash="a" * 64,
        origin_trace_id="ig_trc_oms_503",
        source_updated_at_utc=_NOW,
    )
    res = await adapter.dispatch_consumer(
        base_url="http://oms.local", intent=intent, auth_headers=None
    )
    assert res.is_err
    err = res.unwrap_err()
    assert err.code == "UPSTREAM_HTTP_503"
    assert "OMS is temporarily unavailable" in err.message
    assert "delivery_ledger" not in err.remediation_hint
    assert "ig_grp_" not in err.message
