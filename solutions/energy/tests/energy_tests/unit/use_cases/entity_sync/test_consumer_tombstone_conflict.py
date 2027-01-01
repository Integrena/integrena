"""Pure unit tests for Consumer DELETE tombstone resurrection guard & field-ownership conflicts."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import timedelta

import pytest

from energy.domain.models import ConsumerRecordLifecycleState, EnergyEntity
from energy.use_cases.entity_sync.contracts import (
    ENTITY_SYNC_INBOUND_TOPIC,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    InboundSuppressionReason,
)
from energy.use_cases.entity_sync.inbound_processor import ConsumerInboundSyncProcessor
from energy.use_cases.entity_sync.ports import EntitySyncEventPublisherPort
from energy.use_cases.entity_sync.wiring import EntitySyncInboundStreamHandler
from entity_map import GemLifecycleState, GemOperation, GemSyncStatus
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from pubsub.domain import ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, Result, TransientError

from ....in_memory_consumer_repo import InMemoryConsumerRepo
from ._fakes import FIXED_NOW, RecordingIntentPublisher
from .test_consumer_inbound_sync import APP_SLUGS, PORTAL_ID, SAP_ID, seed_default_routes


@pytest.mark.unit
@pytest.mark.asyncio
async def test_permanent_disconnection_tombstone_blocks_late_resurrection() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    publisher = RecordingIntentPublisher()
    await seed_default_routes(routes)

    now = FIXED_NOW
    processor = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=publisher,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: now,
    )

    seed = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=SAP_ID,
            app_slug="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-DEL-1",
            operation=GemOperation.CREATE,
            account_number="CA-777001",
            payload={"full_name": "Meera Nair"},
            trace_id="ig_trc_del_seed",
            source_updated_at_utc=now,
            initial_discovery_mode=True,
            is_primary=True,
        )
    )
    group_id = seed.unwrap().group_id

    now = FIXED_NOW + timedelta(minutes=5)
    del_res = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=SAP_ID,
            app_slug="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-DEL-1",
            operation=GemOperation.DELETE,
            account_number="CA-777001",
            payload={},
            trace_id="ig_trc_del_exec",
            source_updated_at_utc=now,
            is_primary=True,
        )
    )
    assert del_res.is_ok
    assert len(del_res.unwrap().dispatched_intents) == 3
    assert all(i.operation is GemOperation.DELETE for i in del_res.unwrap().dispatched_intents)
    gem_rows = await gem.list_by_group(entity_type=EnergyEntity.CONSUMER.value, group_id=group_id)
    assert all(g.lifecycle_state is GemLifecycleState.DELETED for g in gem_rows)
    cons_rows = await consumers.list_by_group(group_id)
    assert all(c.record_lifecycle_state is ConsumerRecordLifecycleState.DELETED for c in cons_rows)

    now = FIXED_NOW + timedelta(minutes=10)
    late_res = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=SAP_ID,
            app_slug="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-DEL-1",
            operation=GemOperation.UPDATE,
            account_number="CA-777001",
            payload={"full_name": "Meera Nair Late Retry"},
            trace_id="ig_trc_late_retry",
            source_updated_at_utc=now,
            is_primary=True,
        )
    )
    assert late_res.is_ok
    assert late_res.unwrap().suppressed_reason is InboundSuppressionReason.TOMBSTONE_REJECTED
    assert len(late_res.unwrap().dispatched_intents) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_field_ownership_conflict_protects_sap_billing_fields() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    publisher = RecordingIntentPublisher()
    await seed_default_routes(routes)

    now = FIXED_NOW
    processor = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=publisher,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: now,
    )

    await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=SAP_ID,
            app_slug="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-88",
            operation=GemOperation.CREATE,
            account_number="CA-880088",
            payload={
                "full_name": "Suresh Patil",
                "tariff_category": "LT-DOM",
                "phone": "+91-90001",
            },
            trace_id="ig_trc_own_seed",
            source_updated_at_utc=now,
            initial_discovery_mode=True,
            is_primary=True,
        )
    )

    now = FIXED_NOW + timedelta(minutes=1)
    portal_res = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=PORTAL_ID,
            app_slug="consumer_portal",
            external_entity="User",
            external_id="PORTAL-U-88",
            operation=GemOperation.UPDATE,
            account_number="CA-880088",
            payload={
                "full_name": "Suresh Patil",
                "tariff_category": "HT-IND",
                "phone": "+91-98888",
            },
            trace_id="ig_trc_own_edit",
            source_updated_at_utc=now,
            is_primary=False,
        )
    )
    assert portal_res.is_ok
    intents = portal_res.unwrap().dispatched_intents
    assert len(intents) == 1
    assert intents[0].canonical_fields["tariff_category"] == "LT-DOM"
    assert intents[0].canonical_fields["phone"] == "+91-98888"


class _FlakyKafkaPublisher(EntitySyncEventPublisherPort):
    """Fails once with TransientError to simulate a Kafka blip, then succeeds on retry."""

    def __init__(self) -> None:
        self.fail_next = True
        self.published: list[EntitySyncOutboundIntent] = []

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]:
        if self.fail_next:
            self.fail_next = False
            return Result.fail(
                TransientError(
                    code="KAFKA_BROKER_UNAVAILABLE",
                    message="Simulated transient Kafka publish blip.",
                    remediation_hint="Retry webhook delivery.",
                )
            )
        self.published.extend(intents)
        return Result.ok(len(intents))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_publish_blip_keeps_pending_allows_lossless_retry() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    flaky_pub = _FlakyKafkaPublisher()
    await seed_default_routes(routes)

    processor = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=flaky_pub,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: FIXED_NOW,
    )
    cmd = EntityCrudInboundCommand(
        connection_id=SAP_ID,
        app_slug="sap_isu",
        external_entity="Consumer",
        external_id="SAP-BP-BLIP-1",
        operation=GemOperation.CREATE,
        account_number="CA-BLIP-01",
        payload={"full_name": "Nikhil Verma", "phone": "+91-9012345678"},
        trace_id="ig_trc_blip_1",
        source_updated_at_utc=FIXED_NOW,
        is_primary=True,
    )

    first = await processor.process_inbound(cmd)
    assert first.is_err
    pending_entry = await gem.resolve_by_external(
        connection_id=SAP_ID, external_entity="Consumer", external_id="SAP-BP-BLIP-1"
    )
    assert pending_entry is not None
    assert pending_entry.sync_status is GemSyncStatus.PENDING_CREATE
    assert pending_entry.last_synced_hash is None

    # SAP retries the exact same webhook -> MUST NOT be falsely suppressed as echo!
    retry = await processor.process_inbound(cmd)
    assert retry.is_ok
    assert retry.unwrap().suppressed_echo is False
    assert len(retry.unwrap().dispatched_intents) == 3
    assert len(flaky_pub.published) == 3
    synced_entry = await gem.resolve_by_external(
        connection_id=SAP_ID, external_entity="Consumer", external_id="SAP-BP-BLIP-1"
    )
    assert synced_entry is not None
    assert synced_entry.sync_status is GemSyncStatus.SYNCED
    assert synced_entry.last_synced_hash is not None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_stream_handler_routes_corrupt_transient_valid_verdicts() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    flaky_pub = _FlakyKafkaPublisher()
    await seed_default_routes(routes)

    processor = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=flaky_pub,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: FIXED_NOW,
    )
    handler = EntitySyncInboundStreamHandler(inbound_processor=processor)

    valid_payload = json.dumps(
        {
            "connection_id": SAP_ID,
            "app_slug": "sap_isu",
            "external_entity": "Consumer",
            "external_id": "SAP-BP-STREAM-1",
            "operation": GemOperation.CREATE.value,
            "account_number": "CA-STRM-01",
            "payload": {"full_name": "Kavita Deshmukh", "phone": "+91-9811122233"},
            "trace_id": "ig_trc_strm_1",
            "source_updated_at_utc": FIXED_NOW.isoformat(),
            "is_primary": True,
        }
    ).encode("utf-8")

    bad_msg = ReceivedMessage(
        topic=ENTITY_SYNC_INBOUND_TOPIC,
        ack_token="tok_bad",
        key="k1",
        payload_bytes=b"{not-json",
        headers={},
        timestamp_utc=FIXED_NOW,
        message_id="msg_in_bad",
    )
    blip_msg = ReceivedMessage(
        topic=ENTITY_SYNC_INBOUND_TOPIC,
        ack_token="tok_blip",
        key="CA-STRM-01",
        payload_bytes=valid_payload,
        headers={},
        timestamp_utc=FIXED_NOW,
        message_id="msg_in_blip",
    )
    retry_msg = ReceivedMessage(
        topic=ENTITY_SYNC_INBOUND_TOPIC,
        ack_token="tok_ok",
        key="CA-STRM-01",
        payload_bytes=valid_payload,
        headers={},
        timestamp_utc=FIXED_NOW,
        message_id="msg_in_ok",
    )

    disp = await handler.handle_batch((bad_msg, blip_msg, retry_msg))
    assert disp.verdict_for(bad_msg) is ConsumerVerdict.REJECT
    assert disp.verdict_for(blip_msg) is ConsumerVerdict.NACK
    assert disp.verdict_for(retry_msg) is ConsumerVerdict.ACK
    assert len(flaky_pub.published) == 3
