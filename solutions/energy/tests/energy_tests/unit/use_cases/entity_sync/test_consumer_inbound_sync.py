"""Pure unit tests for Step-1 ConsumerInboundSyncProcessor (Day-0, Create fan-out, Echo loop)."""

from __future__ import annotations

from datetime import timedelta

import pytest

from energy.domain.models import EnergyEntity
from energy.use_cases.entity_sync.contracts import (
    EntityCrudInboundCommand,
    InboundSuppressionReason,
)
from energy.use_cases.entity_sync.inbound_processor import ConsumerInboundSyncProcessor
from entity_map import (
    ConflictPolicy,
    EntitySyncRoute,
    GemOperation,
    SyncDirection,
)
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)

from ....in_memory_consumer_repo import InMemoryConsumerRepo
from ._fakes import FIXED_NOW, RecordingIntentPublisher

SAP_ID = "ig_con_sap_isu"
MDM_ID = "ig_con_oracle_mdm"
OMS_ID = "ig_con_oms"
PORTAL_ID = "ig_con_consumer_portal"
APP_SLUGS = {
    SAP_ID: "sap_isu",
    MDM_ID: "oracle_mdm",
    OMS_ID: "oms",
    PORTAL_ID: "consumer_portal",
}


async def seed_default_routes(route_repo: InMemoryEntitySyncRouteRepository) -> None:
    for name, target_id, direction, owners in (
        ("SAP -> MDM Consumer", MDM_ID, SyncDirection.ONE_WAY, {"tariff_category": SAP_ID}),
        ("SAP -> OMS Consumer", OMS_ID, SyncDirection.ONE_WAY, {"tariff_category": SAP_ID}),
        (
            "SAP <-> Portal Consumer",
            PORTAL_ID,
            SyncDirection.TWO_WAY,
            {"tariff_category": SAP_ID, "phone": PORTAL_ID, "email": PORTAL_ID},
        ),
    ):
        route = EntitySyncRoute.create(
            name=name,
            entity_type=EnergyEntity.CONSUMER.value,
            source_connection_id=SAP_ID,
            target_connection_id=target_id,
            sync_direction=direction,
            synced_fields=("full_name", "phone", "email", "tariff_category", "lifecycle_status"),
            field_owners=owners,
            conflict_policy=ConflictPolicy.FIELD_OWNERSHIP,
            now_utc=FIXED_NOW,
        ).unwrap()
        await route_repo.upsert_route(route)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_day0_initial_sync_stores_per_app_rows_without_fanout() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    publisher = RecordingIntentPublisher()
    await seed_default_routes(routes)

    processor = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=publisher,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: FIXED_NOW,
    )

    group_ids: set[str] = set()
    for i in range(1, 26):
        ca_number = f"CA-{100000 + i}"
        for conn_id, slug, entity_name, prefix, is_primary in (
            (SAP_ID, "sap_isu", "Consumer", "SAP-BP", True),
            (MDM_ID, "oracle_mdm", "Account", "MDM-ACCT", False),
            (OMS_ID, "oms", "Customer", "OMS-CUST", False),
            (PORTAL_ID, "consumer_portal", "User", "PORTAL-U", False),
        ):
            res = await processor.process_inbound(
                EntityCrudInboundCommand(
                    connection_id=conn_id,
                    app_slug=slug,
                    external_entity=entity_name,
                    external_id=f"{prefix}-{i}",
                    operation=GemOperation.CREATE,
                    account_number=ca_number,
                    payload={"full_name": f"Ravi Kumar {i}", "phone": f"+91-98765{i:05d}"},
                    trace_id=f"ig_trc_day0_{slug}_{i}",
                    source_updated_at_utc=FIXED_NOW,
                    initial_discovery_mode=True,
                    is_primary=is_primary,
                )
            )
            assert res.is_ok
            outcome = res.unwrap()
            assert outcome.suppressed_reason is InboundSuppressionReason.INITIAL_DISCOVERY_MODE
            group_ids.add(outcome.group_id)

    assert len(consumers.all_records) == 100
    assert len(group_ids) == 25
    assert len(publisher.published) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_realtime_create_fans_out_to_all_target_apps() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    publisher = RecordingIntentPublisher()
    await seed_default_routes(routes)

    processor = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=publisher,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: FIXED_NOW,
    )

    res = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=SAP_ID,
            app_slug="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-9001",
            operation=GemOperation.CREATE,
            account_number="CA-900001",
            payload={
                "full_name": "Priya Sharma",
                "phone": "+91-9811122233",
                "tariff_category": "LT-DOM",
                "sanctioned_load_kw": "5.00",
            },
            trace_id="ig_trc_nsc_9001",
            source_updated_at_utc=FIXED_NOW,
            is_primary=True,
        )
    )
    assert res.is_ok
    outcome = res.unwrap()
    assert len(outcome.dispatched_intents) == 3
    targets = {i.target_connection_id for i in outcome.dispatched_intents}
    assert targets == {MDM_ID, OMS_ID, PORTAL_ID}
    assert SAP_ID not in targets


@pytest.mark.unit
@pytest.mark.asyncio
async def test_two_way_portal_update_suppresses_echo_loop() -> None:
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

    for conn_id, slug, entity_name, ext_id, primary in (
        (SAP_ID, "sap_isu", "Consumer", "SAP-BP-50", True),
        (PORTAL_ID, "consumer_portal", "User", "PORTAL-U-50", False),
    ):
        await processor.process_inbound(
            EntityCrudInboundCommand(
                connection_id=conn_id,
                app_slug=slug,
                external_entity=entity_name,
                external_id=ext_id,
                operation=GemOperation.CREATE,
                account_number="CA-500050",
                payload={"full_name": "Arjun Mehta", "phone": "+91-9000000001"},
                trace_id="ig_trc_seed_50",
                source_updated_at_utc=now,
                initial_discovery_mode=True,
                is_primary=primary,
            )
        )

    now = FIXED_NOW + timedelta(minutes=1)
    portal_res = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=PORTAL_ID,
            app_slug="consumer_portal",
            external_entity="User",
            external_id="PORTAL-U-50",
            operation=GemOperation.UPDATE,
            account_number="CA-500050",
            payload={"full_name": "Arjun Mehta", "phone": "+91-9999988888"},
            trace_id="ig_trc_portal_edit",
            source_updated_at_utc=now,
            is_primary=False,
        )
    )
    assert portal_res.is_ok
    portal_outcome = portal_res.unwrap()
    assert len(portal_outcome.dispatched_intents) == 1
    assert portal_outcome.dispatched_intents[0].target_connection_id == SAP_ID

    now = FIXED_NOW + timedelta(minutes=2)
    echo_res = await processor.process_inbound(
        EntityCrudInboundCommand(
            connection_id=PORTAL_ID,
            app_slug="consumer_portal",
            external_entity="User",
            external_id="PORTAL-U-50",
            operation=GemOperation.UPDATE,
            account_number="CA-500050",
            payload={"full_name": "Arjun Mehta", "phone": "+91-9999988888"},
            trace_id="ig_trc_portal_echo",
            source_updated_at_utc=now,
            is_primary=False,
        )
    )
    assert echo_res.is_ok
    echo_outcome = echo_res.unwrap()
    assert echo_outcome.suppressed_echo is True
    assert echo_outcome.suppressed_reason is InboundSuppressionReason.ECHO_LOOP_SUPPRESSED
    assert len(echo_outcome.dispatched_intents) == 0
