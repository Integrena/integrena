"""Pure unit tests for EntityMatchMergeService and EntityInitialPushActivities."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import cast

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    PlatformConnectionCategory,
)
from entity_map.domain import (
    EntitySyncRoute,
    GemMatchStatus,
    GemOperation,
    GlobalEntityMapEntry,
    SyncDirection,
)
from entity_map.testing import InMemoryEntitySyncRouteRepository, InMemoryGlobalEntityMapRepository
from entity_sync import (
    EntityCrudInboundCommand,
    EntityInitialPushActivities,
    EntityInitialPushInput,
    EntityMatchMergeService,
    EntityOutboundSyncProcessor,
    build_syncable_entity_registry,
)
from seedwork import DomainError, Result

from ._fakes import (
    InMemoryConnectionRepo,
    InMemoryDeliveryExecutor,
    InMemoryGenericEntityAdapter,
    RecordingOutboundAdapter,
)

_T0 = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


async def _ok_auth(_conn: ConnectionSpec) -> Result[Mapping[str, str], DomainError]:
    return Result.ok({})


@pytest.mark.unit
@pytest.mark.asyncio
async def test_match_merge_service_merges_two_groups_reassigns_rows() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    cmd_a = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Widget",
        external_id="A-1",
        natural_key="W-1",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-1", "name": "Alpha"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_m1",
    )
    cmd_b = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="conn_b",
        app_slug="app_b",
        external_entity="Widget",
        external_id="B-1",
        natural_key="W-1",
        operation=GemOperation.CREATE,
        payload={"widget_code": "W-1", "name": "Alpha B"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_m2",
    )
    rec_a = (
        await adapter.upsert_inbound(cmd_a, group_id="ig_grp_a", now_utc=_T0, existing_id=None)
    ).unwrap()
    rec_b = (
        await adapter.upsert_inbound(cmd_b, group_id="ig_grp_b", now_utc=_T0, existing_id=None)
    ).unwrap()

    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_a",
            entity_type="WIDGET",
            canonical_row_id=rec_a.id,
            connection_id="conn_a",
            external_system="app_a",
            external_entity="Widget",
            external_id="A-1",
            natural_key="W-1",
            match_status=GemMatchStatus.MATCHED,
            now_utc=_T0,
        ).unwrap()
    )
    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_b",
            entity_type="WIDGET",
            canonical_row_id=rec_b.id,
            connection_id="conn_b",
            external_system="app_b",
            external_entity="Widget",
            external_id="B-1",
            natural_key="W-1",
            match_status=GemMatchStatus.UNMATCHED,
            now_utc=_T0,
        ).unwrap()
    )

    svc = EntityMatchMergeService(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        clock=lambda: _T0,
    )
    merged_res = await svc.merge_groups(
        entity_type="WIDGET",
        canonical_group_id="ig_grp_a",
        duplicate_group_id="ig_grp_b",
    )
    assert merged_res.is_ok
    receipt = merged_res.unwrap()
    assert receipt.gem_rows_moved == 1
    assert receipt.entity_rows_moved == 1
    assert len(await adapter.list_by_group("ig_grp_a")) == 2
    assert len(await adapter.list_by_group("ig_grp_b")) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_initial_push_activities_dispatches_pages_skips_synced_rows() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    target_conn = ConnectionSpec.create(
        slug="app_b",
        name="App B",
        category=PlatformConnectionCategory.ERP,
        vendor="app_b",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://app-b.example.local",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_T0,
    ).unwrap()
    route = EntitySyncRoute.create(
        name="push-b",
        entity_type="WIDGET",
        source_connection_id="conn_a",
        target_connection_id=target_conn.id,
        sync_direction=SyncDirection.ONE_WAY,
        allowed_operations=(GemOperation.CREATE, GemOperation.UPDATE),
        synced_fields=("widget_code", "name"),
        now_utc=_T0,
    ).unwrap()
    await route_repo.upsert_route(route)

    for idx in range(3):
        cmd = EntityCrudInboundCommand(
            entity_type="WIDGET",
            connection_id="conn_a",
            app_slug="app_a",
            external_entity="Widget",
            external_id=f"A-{idx}",
            natural_key=f"W-{idx}",
            operation=GemOperation.CREATE,
            payload={"widget_code": f"W-{idx}", "name": f"Item {idx}"},
            source_updated_at_utc=_T0,
            trace_id=f"ig_trc_p{idx}",
            is_primary=True,
        )
        await adapter.upsert_inbound(cmd, group_id=f"ig_grp_{idx}", now_utc=_T0, existing_id=None)

    http_adapter = RecordingOutboundAdapter()
    outbound = EntityOutboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        connection_repo=cast(ConnectionRepositoryPort, InMemoryConnectionRepo((target_conn,))),
        delivery_executor=InMemoryDeliveryExecutor(),
        http_adapter=http_adapter,
        auth_headers_resolver=_ok_auth,
        clock=lambda: _T0,
    )
    acts = EntityInitialPushActivities(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        outbound_processor=outbound,
        clock=lambda: _T0,
    )

    page1 = await acts.push_entity_page(
        EntityInitialPushInput(
            entity_type="WIDGET",
            route_id=route.id,
            target_connection_id=target_conn.id,
            target_app_slug="app_b",
            target_external_entity="Widget",
            origin_trace_id="ig_trc_push_1",
            batch_size=2,
        )
    )
    assert page1.dispatched_count == 2
    assert page1.has_more is True
    assert page1.next_cursor_id is not None

    page2 = await acts.push_entity_page(
        EntityInitialPushInput(
            entity_type="WIDGET",
            route_id=route.id,
            target_connection_id=target_conn.id,
            target_app_slug="app_b",
            target_external_entity="Widget",
            origin_trace_id="ig_trc_push_1",
            after_record_id=page1.next_cursor_id,
            batch_size=2,
        )
    )
    assert page2.dispatched_count == 1
    assert page2.has_more is False

    # Re-running initial push skips all 3 already-synced rows
    rerun = await acts.push_entity_page(
        EntityInitialPushInput(
            entity_type="WIDGET",
            route_id=route.id,
            target_connection_id=target_conn.id,
            target_app_slug="app_b",
            target_external_entity="Widget",
            origin_trace_id="ig_trc_push_2",
            batch_size=10,
        )
    )
    assert rerun.dispatched_count == 0
    assert rerun.failed_count == 0
    assert len(http_adapter.calls) == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_match_merge_reconciles_unmatched_rejects_invalid_inputs() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_anchor",
            entity_type="WIDGET",
            canonical_row_id="ig_r1",
            connection_id="conn_a",
            external_system="app_a",
            external_entity="Widget",
            external_id="A-1",
            natural_key="W-RECON",
            is_origin=True,
            match_status=GemMatchStatus.MATCHED,
            now_utc=_T0,
        ).unwrap()
    )
    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_orphan",
            entity_type="WIDGET",
            canonical_row_id="ig_r2",
            connection_id="conn_b",
            external_system="app_b",
            external_entity="Widget",
            external_id="B-1",
            natural_key="W-RECON",
            is_origin=False,
            match_status=GemMatchStatus.UNMATCHED,
            now_utc=_T0,
        ).unwrap()
    )
    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_lone",
            entity_type="WIDGET",
            canonical_row_id="ig_r3",
            connection_id="conn_b",
            external_system="app_b",
            external_entity="Widget",
            external_id="B-2",
            natural_key="W-LONE",
            is_origin=False,
            match_status=GemMatchStatus.UNMATCHED,
            now_utc=_T0,
        ).unwrap()
    )
    service = EntityMatchMergeService(
        gem_repo=gem_repo, registry=build_syncable_entity_registry((adapter,)), clock=lambda: _T0
    )
    summary = (
        await service.reconcile_unmatched_by_natural_keys(
            entity_type="WIDGET", natural_keys=["W-RECON", "W-LONE"]
        )
    ).unwrap()
    assert summary.scanned_count == 2
    assert summary.merged_count == 1
    assert summary.still_unmatched_count == 1

    bad_type = await service.merge_groups(
        entity_type="UNKNOWN", canonical_group_id="g1", duplicate_group_id="g2"
    )
    assert bad_type.is_err
    same_group = await service.merge_groups(
        entity_type="WIDGET", canonical_group_id="g1", duplicate_group_id="g1"
    )
    assert same_group.is_err
