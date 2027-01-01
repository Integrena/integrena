"""Pure unit tests for dirty-data Match & Merge and Consumer Initial Full Push activity."""

from __future__ import annotations

from typing import cast

import pytest

from connections import ConnectionRepositoryPort
from energy.domain.models import Consumer, EnergyEntity
from energy.use_cases.entity_sync.contracts import InitialPushWorkflowInput
from energy.use_cases.entity_sync.initial_push_workflow import ConsumerInitialPushActivities
from energy.use_cases.entity_sync.match_merge_service import EntityMatchMergeService
from energy.use_cases.entity_sync.outbound_processor import ConsumerOutboundSyncProcessor
from entity_map import GemMatchStatus, GlobalEntityMapEntry
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.discovery import collect_activities_for_tier

from ....in_memory_consumer_repo import InMemoryConsumerRepo
from ._fakes import (
    FIXED_NOW,
    FakeOutboundAdapter,
    InMemoryDeliveryExecutor,
    SimpleConnectionLookup,
)
from .test_consumer_outbound_replay import PORTAL_CONN


@pytest.mark.unit
@pytest.mark.asyncio
async def test_match_merge_reconciles_unmatched_dirty_consumer() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    sap_c = Consumer.create(
        account_number="CA-DIRTY-1",
        full_name="Vikram Singh",
        group_id="ig_grp_canonical",
        source_connection_id="ig_con_sap_isu",
        external_entity_id="SAP-BP-DIRTY",
        is_primary=True,
        updated_at_utc=FIXED_NOW,
    ).unwrap()
    oms_c = Consumer.create(
        account_number="CA-DIRTY-1",
        full_name="V. Singh",
        group_id="ig_grp_orphan",
        source_connection_id="ig_con_oms",
        external_entity_id="OMS-DIRTY",
        is_primary=False,
        updated_at_utc=FIXED_NOW,
    ).unwrap()
    await consumers.upsert(sap_c)
    await consumers.upsert(oms_c)
    await gem.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_canonical",
            entity_type=EnergyEntity.CONSUMER.value,
            canonical_row_id=sap_c.id,
            connection_id="ig_con_sap_isu",
            external_system="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-DIRTY",
            natural_key="CA-DIRTY-1",
            is_origin=True,
            match_status=GemMatchStatus.MATCHED,
            now_utc=FIXED_NOW,
        ).unwrap()
    )
    await gem.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_orphan",
            entity_type=EnergyEntity.CONSUMER.value,
            canonical_row_id=oms_c.id,
            connection_id="ig_con_oms",
            external_system="oms",
            external_entity="Customer",
            external_id="OMS-DIRTY",
            natural_key="CA-DIRTY-1",
            is_origin=False,
            match_status=GemMatchStatus.UNMATCHED,
            now_utc=FIXED_NOW,
        ).unwrap()
    )

    svc = EntityMatchMergeService(gem_repo=gem, consumer_repo=consumers, clock=lambda: FIXED_NOW)
    summary_res = await svc.reconcile_unmatched_by_natural_keys(natural_keys=["CA-DIRTY-1"])
    assert summary_res.is_ok
    assert summary_res.unwrap().merged_count == 1
    merged_gem = await gem.list_by_group(
        entity_type=EnergyEntity.CONSUMER.value, group_id="ig_grp_canonical"
    )
    assert len(merged_gem) == 2
    merged_consumers = await consumers.list_by_group("ig_grp_canonical")
    assert len(merged_consumers) == 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_initial_push_activity_seeds_new_app_skips_synced() -> None:
    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    delivery = InMemoryDeliveryExecutor()
    conns = cast("ConnectionRepositoryPort", SimpleConnectionLookup((PORTAL_CONN,)))
    portal_adapter = FakeOutboundAdapter(app_slug="consumer_portal", external_id_prefix="PORTAL")
    for idx in range(1, 4):
        c = Consumer.create(
            account_number=f"CA-SEED-{idx}",
            full_name=f"Consumer {idx}",
            group_id=f"ig_grp_seed_{idx}",
            source_connection_id="ig_con_sap_isu",
            external_entity_id=f"SAP-{idx}",
            is_primary=True,
            updated_at_utc=FIXED_NOW,
        ).unwrap()
        await consumers.upsert(c)

    outbound = ConsumerOutboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        connection_repo=conns,
        delivery_executor=delivery,
        adapters={"consumer_portal": portal_adapter},
        clock=lambda: FIXED_NOW,
    )
    activities = ConsumerInitialPushActivities(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        outbound_processor=outbound,
        clock=lambda: FIXED_NOW,
    )
    discovered = collect_activities_for_tier((activities,), WorkflowTaskQueue.DEFAULT)
    assert len(discovered) == 1
    req = InitialPushWorkflowInput(
        route_id="ig_esr_seed_portal",
        target_connection_id=PORTAL_CONN.id,
        target_app_slug="consumer_portal",
        target_external_entity="User",
        origin_trace_id="ig_trc_initial_push",
        batch_size=10,
    )
    first = await activities.push_consumer_page(req)
    assert first.dispatched_count == 3
    assert first.failed_count == 0
    assert first.has_more is False

    second = await activities.push_consumer_page(req)
    assert second.dispatched_count == 0
    assert len(portal_adapter.calls) == 3
