"""Pure unit tests for platform EntityInboundSyncProcessor (echo, conflict, tombstone, fan-out)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from entity_map.domain import (
    ConflictPolicy,
    EntitySyncDispatchMode,
    EntitySyncRoute,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    SyncDirection,
    compute_route_projected_hash,
)
from entity_map.testing import InMemoryEntitySyncRouteRepository, InMemoryGlobalEntityMapRepository
from entity_sync import (
    EntityCrudInboundCommand,
    EntityInboundSyncProcessor,
    InboundSuppressionReason,
    build_syncable_entity_registry,
)

from ._fakes import InMemoryGenericEntityAdapter, RecordingIntentPublisher

_T0 = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


def _route(
    *,
    src: str = "conn_a",
    dst: str = "conn_b",
    direction: SyncDirection = SyncDirection.TWO_WAY,
    policy: ConflictPolicy = ConflictPolicy.LAST_WRITE_WINS,
    synced_fields: tuple[str, ...] = ("widget_code", "name", "email", "status"),
) -> EntitySyncRoute:
    return EntitySyncRoute.create(
        name=f"{src}-to-{dst}",
        entity_type="WIDGET",
        source_connection_id=src,
        target_connection_id=dst,
        sync_direction=direction,
        allowed_operations=(GemOperation.CREATE, GemOperation.UPDATE, GemOperation.DELETE),
        synced_fields=synced_fields,
        conflict_policy=policy,
        dispatch_mode=EntitySyncDispatchMode.FAST_STREAM,
        now_utc=_T0,
    ).unwrap()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_create_persists_per_app_row_emits_outbound_intent() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    await route_repo.upsert_route(_route())
    pub = RecordingIntentPublisher()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        intent_publisher=pub,
        clock=lambda: _T0,
    )

    cmd = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-100",
        natural_key="W-100",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-100", "name": "Sensor Alpha", "status": "ACTIVE"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_01",
    )

    res = await proc.process_inbound(cmd)
    assert res.is_ok
    outcome = res.unwrap()
    assert outcome.suppressed_reason is None
    assert len(outcome.dispatched_intents) == 1
    assert len(pub.published) == 1
    assert pub.published[0].target_connection_id == "conn_b"
    assert pub.published[0].operation is GemOperation.CREATE


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_echo_suppresses_with_zero_db_writes() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    await route_repo.upsert_route(_route())
    pub = RecordingIntentPublisher()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        intent_publisher=pub,
        clock=lambda: _T0,
    )

    first = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-200",
        natural_key="W-200",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-200", "name": "Valve", "status": "ACTIVE"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_02",
    )
    assert (await proc.process_inbound(first)).is_ok
    assert adapter.upsert_inbound_calls == 1
    pub.published.clear()

    echo = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-200",
        natural_key="W-200",
        operation=GemOperation.UPDATE,
        payload={"widget_code": "W-200", "name": "Valve", "status": "ACTIVE"},
        source_updated_at_utc=_T0 + timedelta(seconds=5),
        trace_id="ig_trc_03",
    )
    res2 = await proc.process_inbound(echo)
    assert res2.is_ok
    outcome2 = res2.unwrap()
    assert outcome2.suppressed_reason is InboundSuppressionReason.ECHO_LOOP_SUPPRESSED
    assert adapter.upsert_inbound_calls == 1
    assert pub.published == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_delete_tombstones_group_rejects_stale_resurrection() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    await route_repo.upsert_route(_route())
    pub = RecordingIntentPublisher()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        intent_publisher=pub,
        clock=lambda: _T0,
    )

    create_cmd = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-300",
        natural_key="W-300",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-300", "name": "Relay", "status": "ACTIVE"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_04",
    )
    created = (await proc.process_inbound(create_cmd)).unwrap()

    del_cmd = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-300",
        natural_key="W-300",
        operation=GemOperation.DELETE,
        payload={"widget_code": "W-300", "name": "Relay", "status": "DELETED"},
        source_updated_at_utc=_T0 + timedelta(seconds=10),
        trace_id="ig_trc_05",
    )
    deleted = (await proc.process_inbound(del_cmd)).unwrap()
    assert deleted.suppressed_reason is None
    assert all(
        r.record_lifecycle_state == "DELETED" for r in await adapter.list_by_group(created.group_id)
    )

    stale_update = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-300",
        natural_key="W-300",
        operation=GemOperation.UPDATE,
        payload={"widget_code": "W-300", "name": "Zombie", "status": "ACTIVE"},
        source_updated_at_utc=_T0 + timedelta(seconds=2),
        trace_id="ig_trc_06",
    )
    res_stale = await proc.process_inbound(stale_update)
    assert res_stale.is_ok
    assert res_stale.unwrap().suppressed_reason is InboundSuppressionReason.TOMBSTONE_REJECTED


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_manual_conflict_queue_holds_intent_without_fanout() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    await route_repo.upsert_route(_route(policy=ConflictPolicy.MANUAL_CONFLICT_QUEUE))
    pub = RecordingIntentPublisher()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        intent_publisher=pub,
        clock=lambda: _T0,
    )

    c1 = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-400",
        natural_key="W-400",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-400", "name": "Original", "status": "ACTIVE"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_07",
    )
    out1 = (await proc.process_inbound(c1)).unwrap()
    pub.published.clear()

    peer_cmd = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_b",
        app_slug="app_b",
        external_entity="Widget",
        external_id="B-400",
        natural_key="W-400",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-400", "name": "Different B", "status": "ACTIVE"},
        source_updated_at_utc=_T0 + timedelta(seconds=1),
        trace_id="ig_trc_peer_b",
    )
    peer_rec = (
        await adapter.upsert_inbound(
            peer_cmd, group_id=out1.group_id, now_utc=_T0 + timedelta(seconds=1), existing_id=None
        )
    ).unwrap()
    peer_hash = compute_route_projected_hash(
        {"widget_code": "W-400", "name": "Different B", "status": "ACTIVE"},
        ("widget_code", "name", "email", "status"),
    )
    peer_entry = GlobalEntityMapEntry.create(
        group_id=out1.group_id,
        entity_type="WIDGET",
        canonical_row_id=peer_rec.id,
        connection_id="conn_b",
        external_system="app_b",
        external_entity="Widget",
        external_id="B-400",
        natural_key="W-400",
        last_synced_hash=peer_hash,
        sync_status=GemSyncStatus.SYNCED,
        last_event_at_utc=_T0 + timedelta(seconds=1),
        now_utc=_T0 + timedelta(seconds=1),
    ).unwrap()
    await gem_repo.upsert(peer_entry)

    c2 = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-400",
        natural_key="W-400",
        operation=GemOperation.UPDATE,
        payload={"widget_code": "W-400", "name": "Conflicting A", "status": "ACTIVE"},
        source_updated_at_utc=_T0 + timedelta(seconds=5),
        trace_id="ig_trc_08",
    )
    out2 = (await proc.process_inbound(c2)).unwrap()
    assert out2.suppressed_reason is InboundSuppressionReason.CONFLICT_HELD
    assert pub.published == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_initial_discovery_mode_suppresses_outbound_fanout() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    await route_repo.upsert_route(_route())
    pub = RecordingIntentPublisher()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        intent_publisher=pub,
        clock=lambda: _T0,
    )

    cmd = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-500",
        natural_key="W-500",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-500", "name": "Backfill Row", "status": "ACTIVE"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_09",
        initial_discovery_mode=True,
    )
    out = (await proc.process_inbound(cmd)).unwrap()
    assert out.suppressed_reason is InboundSuppressionReason.INITIAL_DISCOVERY_MODE
    assert pub.published == []
