"""Real PostgreSQL 16 nested-SAVEPOINT integration tests for GOLD GEM, Sync Routes & Consumer."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    SqlAlchemyConnectionRepository,
)
from energy.data.repositories import SqlAlchemyConsumerRepository
from energy.domain.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRecordLifecycleState,
    EnergyEntity,
)
from entity_map import (
    ConflictPolicy,
    EntitySyncDispatchMode,
    EntitySyncRoute,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    SqlAlchemyEntitySyncRouteRepository,
    SqlAlchemyGlobalEntityMapRepository,
    SyncDirection,
    compute_route_projected_hash,
)

_T0 = datetime(2026, 12, 31, 10, 0, 0, tzinfo=UTC)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_per_app_consumers_share_ca_number_with_single_active_primary(
    db_session: AsyncSession,
) -> None:
    """Verify energy_0008 partial unique indexes allow 4 per-app rows per CA Number."""
    repo = SqlAlchemyConsumerRepository(db_session)
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    suffix = uuid4().hex[:8]
    ca_num = f"CA-PG-{suffix}"
    group_id = f"ig_grp_pg_{suffix}"

    sap_conn = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"sap-pg-{suffix}",
                name=f"SAP PG {suffix}",
                category="CIS_ERP",
                vendor="sap_isu",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://sap.pg.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()
    mdm_conn = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"mdm-pg-{suffix}",
                name=f"MDM PG {suffix}",
                category="MDM",
                vendor="oracle_mdm",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://mdm.pg.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()
    portal_conn = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"portal-pg-{suffix}",
                name=f"Portal PG {suffix}",
                category="CIS_ERP",
                vendor="consumer_portal",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://portal.pg.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()

    sap = Consumer.create(
        account_number=ca_num,
        full_name="Rajesh Kumar",
        tariff_category="LT-DOM",
        sanctioned_load_kw=Decimal("5.500"),
        phone="+91-9876543210",
        group_id=group_id,
        source_connection_id=sap_conn.id,
        external_entity_id=f"SAP-BP-{suffix}",
        is_primary=True,
        vendor_attributes={"division": "SOUTH-1"},
        updated_at_utc=_T0,
    ).unwrap()
    mdm = Consumer.create(
        account_number=ca_num,
        full_name="Rajesh Kumar",
        tariff_category="LT-DOM",
        sanctioned_load_kw=Decimal("5.500"),
        phone="+91-9876543210",
        group_id=group_id,
        source_connection_id=mdm_conn.id,
        external_entity_id=f"MDM-ACC-{suffix}",
        is_primary=False,
        updated_at_utc=_T0,
    ).unwrap()
    portal = Consumer.create(
        account_number=ca_num,
        full_name="Rajesh Kumar",
        phone="+91-9999988888",
        group_id=group_id,
        source_connection_id=portal_conn.id,
        external_entity_id=f"PORTAL-U-{suffix}",
        is_primary=False,
        updated_at_utc=_T0,
    ).unwrap()

    assert (await repo.upsert(sap)).is_ok
    assert (await repo.upsert(mdm)).is_ok
    assert (await repo.upsert(portal)).is_ok

    group_rows = await repo.list_by_group(group_id)
    assert len(group_rows) == 3
    assert group_rows[0].is_primary is True
    assert group_rows[0].vendor_attributes["division"] == "SOUTH-1"

    primary_by_ca = await repo.get_by_account_number(ca_num)
    assert primary_by_ca is not None
    assert primary_by_ca.is_primary is True

    by_conn_ext = await repo.get_by_connection_external(
        connection_id=portal_conn.id,
        external_entity_id=f"PORTAL-U-{suffix}",
    )
    assert by_conn_ext is not None
    assert by_conn_ext.phone == "+91-9999988888"

    tomb_res = await repo.tombstone_by_group(
        group_id=group_id, updated_at_utc=_T0 + timedelta(minutes=5)
    )
    assert tomb_res.is_ok
    assert tomb_res.unwrap() == 3
    tombstoned = await repo.list_by_group(group_id)
    assert all(r.record_lifecycle_state is ConsumerRecordLifecycleState.DELETED for r in tombstoned)
    assert all(
        r.lifecycle_status is ConsumerLifecycleStatus.PERMANENT_DISCONNECTED for r in tombstoned
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_gold_gem_batched_lookup_tombstone_group_merge(
    db_session: AsyncSession,
) -> None:
    """Verify platform_0012 GEM batch lookup, partial failure index, tombstone CHECK & merge."""
    gem = SqlAlchemyGlobalEntityMapRepository(db_session)
    suffix = uuid4().hex[:8]
    grp_a = f"ig_grp_a_{suffix}"
    grp_b = f"ig_grp_b_{suffix}"
    conn_sap = f"ig_con_sap_{suffix}"
    conn_oms = f"ig_con_oms_{suffix}"
    hash_v1 = compute_route_projected_hash({"account_number": f"CA-{suffix}", "phone": "+91-1"})

    e_sap = GlobalEntityMapEntry.create(
        group_id=grp_a,
        entity_type=EnergyEntity.CONSUMER.value,
        canonical_row_id=f"ig_cns_sap_{suffix}",
        connection_id=conn_sap,
        external_system="sap_isu",
        external_entity="Consumer",
        external_id=f"SAP-{suffix}",
        natural_key=f"CA-{suffix}",
        is_origin=True,
        match_status=GemMatchStatus.MATCHED,
        sync_status=GemSyncStatus.SYNCED,
        last_synced_hash=hash_v1,
        last_synced_at_utc=_T0,
        last_trace_id=f"ig_trc_{suffix}",
        now_utc=_T0,
    ).unwrap()
    e_oms = GlobalEntityMapEntry.create(
        group_id=grp_b,
        entity_type=EnergyEntity.CONSUMER.value,
        canonical_row_id=f"ig_cns_oms_{suffix}",
        connection_id=conn_oms,
        external_system="oms",
        external_entity="Customer",
        external_id=f"OMS-{suffix}",
        natural_key=f"CA-{suffix}",
        is_origin=False,
        match_status=GemMatchStatus.UNMATCHED,
        sync_status=GemSyncStatus.FAILED,
        last_error_code="UPSTREAM_HTTP_503",
        last_error_summary="OMS timeout",
        now_utc=_T0,
    ).unwrap()

    assert (await gem.upsert(e_sap)).is_ok
    assert (await gem.upsert(e_oms)).is_ok

    # Batched multi-group lookup (single IN query)
    batched = await gem.list_by_groups_for_connection(
        entity_type=EnergyEntity.CONSUMER.value,
        group_ids=(grp_b, grp_a, "ig_grp_nonexistent"),
        connection_id=conn_oms,
    )
    assert list(batched.keys()) == [grp_b]
    assert batched[grp_b][0].external_id == f"OMS-{suffix}"

    # Failure partial index lookup
    failures = await gem.list_by_sync_status(
        sync_statuses=(GemSyncStatus.FAILED,),
        entity_type=EnergyEntity.CONSUMER.value,
        limit=100,
    )
    assert any(r.external_id == f"OMS-{suffix}" for r in failures)

    # Atomic group merge moves UNMATCHED OMS row into canonical grp_a
    merge_res = await gem.merge_groups(
        entity_type=EnergyEntity.CONSUMER.value,
        source_group_id=grp_b,
        target_group_id=grp_a,
        merged_at_utc=_T0 + timedelta(minutes=1),
        trace_id=f"ig_trc_merge_{suffix}",
    )
    assert merge_res.is_ok
    assert merge_res.unwrap() == 1
    merged_rows = await gem.list_by_group(entity_type=EnergyEntity.CONSUMER.value, group_id=grp_a)
    assert len(merged_rows) == 2

    # Tombstone protects against late upsert resurrection via PG CHECK & SQL guard
    tomb_res = await gem.tombstone_group(
        entity_type=EnergyEntity.CONSUMER.value,
        group_id=grp_a,
        deleted_at_utc=_T0 + timedelta(minutes=2),
        trace_id=f"ig_trc_del_{suffix}",
    )
    assert tomb_res.is_ok
    assert tomb_res.unwrap() == 2
    late_res = await gem.upsert(
        GlobalEntityMapEntry.create(
            group_id=grp_a,
            entity_type=EnergyEntity.CONSUMER.value,
            canonical_row_id=f"ig_cns_sap_{suffix}",
            connection_id=conn_sap,
            external_system="sap_isu",
            external_entity="Consumer",
            external_id=f"SAP-{suffix}",
            natural_key=f"CA-{suffix}",
            sync_status=GemSyncStatus.SYNCED,
            now_utc=_T0 + timedelta(minutes=5),
        ).unwrap()
    )
    assert late_res.is_err
    assert late_res.unwrap_err().code == "GEM_TOMBSTONED_RESURRECTION_BLOCKED"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_entity_sync_route_crud_two_way_source_lookup(
    db_session: AsyncSession,
) -> None:
    """Verify platform_0012 entity_sync_routes CRUD, TWO_WAY reverse lookup, and limit clamp."""
    repo = SqlAlchemyEntitySyncRouteRepository(db_session)
    suffix = uuid4().hex[:8]
    conn_sap = f"ig_con_sap_{suffix}"
    conn_portal = f"ig_con_portal_{suffix}"

    route = EntitySyncRoute.create(
        name=f"SAP <-> Portal Consumer ({suffix})",
        entity_type=EnergyEntity.CONSUMER.value,
        source_connection_id=conn_sap,
        target_connection_id=conn_portal,
        sync_direction=SyncDirection.TWO_WAY,
        allowed_operations=(GemOperation.CREATE, GemOperation.UPDATE, GemOperation.DELETE),
        synced_fields=("account_number", "full_name", "phone"),
        conflict_policy=ConflictPolicy.FIELD_OWNERSHIP,
        field_owners={"full_name": conn_sap, "phone": conn_portal},
        dispatch_mode=EntitySyncDispatchMode.FAST_STREAM,
        now_utc=_T0,
    ).unwrap()

    saved = (await repo.upsert_route(route)).unwrap()
    # Forward lookup from SAP
    from_sap = await repo.list_routes_for_source(
        entity_type=EnergyEntity.CONSUMER.value, source_connection_id=conn_sap
    )
    assert any(r.id == saved.id for r in from_sap)
    # Reverse lookup from Portal (TWO_WAY!)
    from_portal = await repo.list_routes_for_source(
        entity_type=EnergyEntity.CONSUMER.value, source_connection_id=conn_portal
    )
    assert any(r.id == saved.id for r in from_portal)

    # Toggle disabled -> excluded from active source lookup
    toggled = (
        await repo.set_enabled(
            route_id=saved.id, is_enabled=False, updated_at_utc=_T0 + timedelta(minutes=1)
        )
    ).unwrap()
    assert toggled.is_enabled is False
    assert (
        await repo.list_routes_for_source(
            entity_type=EnergyEntity.CONSUMER.value, source_connection_id=conn_portal
        )
        == []
    )

    # Bounded list_routes
    limited = await repo.list_routes(entity_type=EnergyEntity.CONSUMER.value, limit=1)
    assert len(limited) <= 1

    # Delete route
    deleted = (await repo.delete_route(saved.id)).unwrap()
    assert deleted is True
    assert await repo.get_by_id(saved.id) is None
