"""Pure unit tests for Step-2 outbound dispatch, partial 503 Replay, and stream frame handling."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import cast

import pytest

from connections import ConnectionRepositoryPort
from energy.domain.models import EnergyEntity
from energy.use_cases.entity_sync.contracts import (
    ENTITY_SYNC_OUTBOUND_TOPIC,
    EntitySyncOutboundIntent,
)
from energy.use_cases.entity_sync.outbound_adapters import HttpConsumerOutboundAdapter
from energy.use_cases.entity_sync.outbound_processor import ConsumerOutboundSyncProcessor
from energy.use_cases.entity_sync.wiring import EntitySyncOutboundStreamHandler
from entity_map import (
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    compute_route_projected_hash,
)
from entity_map.testing import InMemoryGlobalEntityMapRepository
from http_client import HttpClientPort, HttpResponseSnapshot
from pubsub.domain import ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, ErrorCategory, JsonDict, Result, TransientError

from ....in_memory_consumer_repo import InMemoryConsumerRepo
from ._fakes import (
    FIXED_NOW,
    FakeOutboundAdapter,
    InMemoryDeliveryExecutor,
    SimpleConnectionLookup,
    make_discom_connection,
    make_upstream_503_error,
)

MDM_CONN = make_discom_connection(
    conn_id="ig_con_oracle_mdm", slug="oracle_mdm", name="Oracle MDM", vendor="oracle_mdm"
)
OMS_CONN = make_discom_connection(
    conn_id="ig_con_oms", slug="oms", name="OMS", vendor="oms", category="OMS"
)
PORTAL_CONN = make_discom_connection(
    conn_id="ig_con_portal",
    slug="consumer_portal",
    name="Consumer Portal",
    vendor="consumer_portal",
)


class _StatusHttpClient:
    """Deterministic HttpClientPort returning a fixed HTTP status code."""

    def __init__(self, status_code: int) -> None:
        self._status_code = status_code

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
        _ = (method, headers, json_body, content, content_factory, params)
        return Result.ok(
            HttpResponseSnapshot(
                status_code=self._status_code,
                headers={},
                body_bytes=b'{"error":"unauthorized"}',
                url=url,
                attempts=1,
            )
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_partial_503_failure_isolates_oms_for_single_app_replay() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    delivery = InMemoryDeliveryExecutor()
    conns = cast(
        "ConnectionRepositoryPort",
        SimpleConnectionLookup((MDM_CONN, OMS_CONN, PORTAL_CONN)),
    )
    mdm_adapter = FakeOutboundAdapter(app_slug="oracle_mdm", external_id_prefix="MDM")
    oms_adapter = FakeOutboundAdapter(
        app_slug="oms",
        external_id_prefix="OMS",
        fail_with_error=make_upstream_503_error("oms"),
    )
    portal_adapter = FakeOutboundAdapter(app_slug="consumer_portal", external_id_prefix="PORTAL")

    processor = ConsumerOutboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        connection_repo=conns,
        delivery_executor=delivery,
        adapters={
            "oracle_mdm": mdm_adapter,
            "oms": oms_adapter,
            "consumer_portal": portal_adapter,
        },
        clock=lambda: FIXED_NOW,
    )

    fields: JsonDict = {"account_number": "CA-200100", "full_name": "Kavita Rao"}
    proj_hash = compute_route_projected_hash(fields)
    intents = tuple(
        EntitySyncOutboundIntent.create(
            route_id=f"ig_esr_{slug}",
            group_id="ig_grp_ca_200100",
            entity_type=EnergyEntity.CONSUMER.value,
            operation=GemOperation.CREATE,
            source_connection_id="ig_con_sap_isu",
            target_connection_id=conn.id,
            target_app_slug=slug,
            target_external_entity=entity_name,
            target_external_id=None,
            canonical_fields=fields,
            projected_hash=proj_hash,
            origin_trace_id="ig_trc_nsc_200100",
            source_updated_at_utc=FIXED_NOW,
        )
        for conn, slug, entity_name in (
            (MDM_CONN, "oracle_mdm", "Account"),
            (OMS_CONN, "oms", "Customer"),
            (PORTAL_CONN, "consumer_portal", "User"),
        )
    )

    outcomes = await processor.dispatch_batch(intents)
    status_by_conn = {o.target_connection_id: o.status for o in outcomes}
    assert status_by_conn[MDM_CONN.id] is GemSyncStatus.SYNCED
    assert status_by_conn[PORTAL_CONN.id] is GemSyncStatus.SYNCED
    assert status_by_conn[OMS_CONN.id] is GemSyncStatus.FAILED

    failed_rows = await gem.list_by_sync_status(sync_statuses=(GemSyncStatus.FAILED,))
    assert len(failed_rows) == 1
    assert failed_rows[0].connection_id == OMS_CONN.id
    assert failed_rows[0].last_error_code == "UPSTREAM_HTTP_503"

    oms_adapter.fail_with_error = None
    replay_outcome = await processor.dispatch_intent(intents[1])
    assert replay_outcome.status is GemSyncStatus.SYNCED
    assert len(mdm_adapter.calls) == 1
    assert len(portal_adapter.calls) == 1
    assert len(oms_adapter.calls) == 2
    assert await gem.list_by_sync_status(sync_statuses=(GemSyncStatus.FAILED,)) == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbound_adapter_isolates_target_401_as_upstream_502() -> None:
    http = cast("HttpClientPort", _StatusHttpClient(401))
    adapter = HttpConsumerOutboundAdapter(
        app_slug="oms", endpoint_path="/api/v1/customers", http_client=http
    )
    intent = EntitySyncOutboundIntent.create(
        route_id="ig_esr_oms",
        group_id="ig_grp_auth_1",
        entity_type=EnergyEntity.CONSUMER.value,
        operation=GemOperation.CREATE,
        source_connection_id="ig_con_sap_isu",
        target_connection_id=OMS_CONN.id,
        target_app_slug="oms",
        target_external_entity="Customer",
        target_external_id=None,
        canonical_fields={"account_number": "CA-401"},
        projected_hash=compute_route_projected_hash({"account_number": "CA-401"}),
        origin_trace_id="ig_trc_401",
        source_updated_at_utc=FIXED_NOW,
    )
    res = await adapter.dispatch_consumer(
        base_url="https://oms.discom.internal", intent=intent, auth_headers=None
    )
    assert res.is_err
    err = res.unwrap_err()
    assert err.code == "UPSTREAM_TARGET_AUTH_REJECTED"
    assert err.category is ErrorCategory.UPSTREAM_FAILURE


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbound_stream_handler_rejects_corrupt_frame() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    delivery = InMemoryDeliveryExecutor()
    conns = cast("ConnectionRepositoryPort", SimpleConnectionLookup((PORTAL_CONN,)))
    portal_adapter = FakeOutboundAdapter(app_slug="consumer_portal", external_id_prefix="PORTAL")
    processor = ConsumerOutboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        connection_repo=conns,
        delivery_executor=delivery,
        adapters={"consumer_portal": portal_adapter},
        clock=lambda: FIXED_NOW,
    )
    handler = EntitySyncOutboundStreamHandler(outbound_processor=processor)
    valid_intent = EntitySyncOutboundIntent.create(
        route_id="ig_esr_portal",
        group_id="ig_grp_stream_1",
        entity_type=EnergyEntity.CONSUMER.value,
        operation=GemOperation.CREATE,
        source_connection_id="ig_con_sap_isu",
        target_connection_id=PORTAL_CONN.id,
        target_app_slug="consumer_portal",
        target_external_entity="User",
        target_external_id=None,
        canonical_fields={"account_number": "CA-STR-1", "full_name": "Deepa Joshi"},
        projected_hash=compute_route_projected_hash({"account_number": "CA-STR-1"}),
        origin_trace_id="ig_trc_stream_1",
        source_updated_at_utc=FIXED_NOW,
    )
    msgs = (
        ReceivedMessage(
            topic=ENTITY_SYNC_OUTBOUND_TOPIC,
            ack_token="tok_bad",
            key="bad",
            payload_bytes=b"{not-json",
            headers={},
            timestamp_utc=FIXED_NOW,
            message_id="msg_bad",
        ),
        ReceivedMessage(
            topic=ENTITY_SYNC_OUTBOUND_TOPIC,
            ack_token="tok_ok",
            key=valid_intent.group_id,
            payload_bytes=json.dumps(valid_intent.to_json_dict()).encode("utf-8"),
            headers={},
            timestamp_utc=FIXED_NOW,
            message_id="msg_ok",
        ),
    )
    disp = await handler.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.ACK
    assert len(portal_adapter.calls) == 1


class _FailingUpsertGemRepo(InMemoryGlobalEntityMapRepository):
    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        _ = entry
        return Result.fail(
            TransientError(
                code="PG_CONNECTION_LOST",
                message="Simulated Postgres write outage.",
                remediation_hint="NACK Kafka offset so message redelivers when PG recovers.",
            )
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_nacks_message_when_gem_postgres_upsert_fails() -> None:
    consumers = InMemoryConsumerRepo()
    gem = _FailingUpsertGemRepo()
    delivery = InMemoryDeliveryExecutor()
    conns = cast("ConnectionRepositoryPort", SimpleConnectionLookup((PORTAL_CONN,)))
    portal_adapter = FakeOutboundAdapter(app_slug="consumer_portal", external_id_prefix="PORTAL")
    processor = ConsumerOutboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        connection_repo=conns,
        delivery_executor=delivery,
        adapters={"consumer_portal": portal_adapter},
        clock=lambda: FIXED_NOW,
    )
    handler = EntitySyncOutboundStreamHandler(outbound_processor=processor)
    intent = EntitySyncOutboundIntent.create(
        route_id="ig_esr_portal",
        group_id="ig_grp_pg_fail",
        entity_type=EnergyEntity.CONSUMER.value,
        operation=GemOperation.CREATE,
        source_connection_id="ig_con_sap_isu",
        target_connection_id=PORTAL_CONN.id,
        target_app_slug="consumer_portal",
        target_external_entity="User",
        target_external_id=None,
        canonical_fields={"account_number": "CA-PG-1", "full_name": "Meena Iyer"},
        projected_hash=compute_route_projected_hash({"account_number": "CA-PG-1"}),
        origin_trace_id="ig_trc_pg_fail",
        source_updated_at_utc=FIXED_NOW,
    )
    msg = ReceivedMessage(
        topic=ENTITY_SYNC_OUTBOUND_TOPIC,
        ack_token="tok_pg_fail",
        key=intent.group_id,
        payload_bytes=json.dumps(intent.to_json_dict()).encode("utf-8"),
        headers={},
        timestamp_utc=FIXED_NOW,
        message_id="msg_pg_fail",
    )
    disp = await handler.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK
