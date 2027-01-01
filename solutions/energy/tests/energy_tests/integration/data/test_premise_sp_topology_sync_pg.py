"""Real PG16 nested-SAVEPOINT tests for per-app Premise, ServicePoint, and GridTopology sync."""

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
from energy.data.repositories import (
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyOpsReadRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyServicePointRepository,
)
from energy.domain.models import (
    CommodityType,
    EntityRecordLifecycleState,
    GridTopology,
    MeterAsset,
    MeterLifecycleStatus,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServicePoint,
    ServicePointLifecycleStatus,
)

_T0 = datetime(2027, 1, 1, 10, 0, 0, tzinfo=UTC)


async def _seed_two_connections(
    db_session: AsyncSession, suffix: str
) -> tuple[ConnectionSpec, ConnectionSpec]:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    src = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"sap-e10-{suffix}",
                name=f"SAP E10 {suffix}",
                category="CIS_ERP",
                vendor="sap_isu",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://sap.e10.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()
    dst = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"oms-e10-{suffix}",
                name=f"OMS E10 {suffix}",
                category="OMS",
                vendor="oms",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://oms.e10.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()
    return src, dst


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_per_app_premise_isolation_merge_tombstone(db_session: AsyncSession) -> None:
    """Verify energy_0010 per-app partial unique indexes and group lifecycle for Premise."""
    suffix = uuid4().hex[:8]
    sap, oms = await _seed_two_connections(db_session, suffix)
    repo = SqlAlchemyPremiseRepository(db_session)
    code = f"PRM-PG-{suffix}"
    grp_a, grp_b = f"ig_grp_pa_{suffix}", f"ig_grp_pb_{suffix}"

    sap_row = Premise.create(
        premise_code=code,
        street_address="100 Grid Ave",
        city="Austin",
        state_region="TX",
        postal_code="78701",
        premise_type=PremiseType.COMMERCIAL,
        latitude=Decimal("30.267153"),
        longitude=Decimal("-97.743061"),
        group_id=grp_a,
        source_connection_id=sap.id,
        external_entity_id=f"SAP-PRM-{suffix}",
        is_primary=True,
        updated_at_utc=_T0,
    ).unwrap()
    oms_row = Premise.create(
        premise_code=code,
        street_address="100 Grid Ave",
        city="Austin",
        group_id=grp_b,
        source_connection_id=oms.id,
        external_entity_id=f"OMS-PRM-{suffix}",
        is_primary=False,
        updated_at_utc=_T0,
    ).unwrap()
    assert (await repo.upsert(sap_row)).is_ok
    assert (await repo.upsert(oms_row)).is_ok

    fetched = await repo.get_by_connection_external(
        connection_id=oms.id, external_entity_id=f"OMS-PRM-{suffix}"
    )
    assert fetched is not None and fetched.is_primary is False

    moved = await repo.reassign_group(
        from_group_id=grp_b, to_group_id=grp_a, updated_at_utc=_T0 + timedelta(minutes=1)
    )
    assert moved.is_ok and moved.unwrap() == 1
    assert len(await repo.list_by_group(grp_a)) == 2
    assert any(p.id == sap_row.id for p in await repo.list_primary_page(limit=1000))

    tomb = await repo.tombstone_by_group(group_id=grp_a, updated_at_utc=_T0 + timedelta(minutes=2))
    assert tomb.is_ok and tomb.unwrap() == 2
    assert all(
        r.record_lifecycle_state is EntityRecordLifecycleState.DELETED
        for r in await repo.list_by_group(grp_a)
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_per_app_service_point_grid_topology_sync(db_session: AsyncSession) -> None:
    """Verify energy_0010 per-app isolation, merge, and tombstone for ServicePoint & Topology."""
    suffix = uuid4().hex[:8]
    sap, oms = await _seed_two_connections(db_session, suffix)
    sp_repo = SqlAlchemyServicePointRepository(db_session)
    topo_repo = SqlAlchemyGridTopologyRepository(db_session)
    sp_code = f"SP-PG-{suffix}"

    sp_grp_a, sp_grp_b = f"ig_grp_spa_{suffix}", f"ig_grp_spb_{suffix}"
    sp_sap = ServicePoint.create(
        service_point_code=sp_code,
        premise_code=f"PRM-{suffix}",
        commodity_type=CommodityType.ELECTRIC,
        lifecycle_status=ServicePointLifecycleStatus.ENERGIZED,
        group_id=sp_grp_a,
        source_connection_id=sap.id,
        external_entity_id=f"SAP-SP-{suffix}",
        is_primary=True,
        updated_at_utc=_T0,
    ).unwrap()
    sp_oms = ServicePoint.create(
        service_point_code=sp_code,
        premise_code=f"PRM-{suffix}",
        commodity_type=CommodityType.ELECTRIC,
        lifecycle_status=ServicePointLifecycleStatus.ENERGIZED,
        group_id=sp_grp_b,
        source_connection_id=oms.id,
        external_entity_id=f"OMS-SP-{suffix}",
        is_primary=False,
        updated_at_utc=_T0,
    ).unwrap()
    assert (await sp_repo.upsert(sp_sap)).is_ok
    assert (await sp_repo.upsert(sp_oms)).is_ok
    assert (
        await sp_repo.reassign_group(
            from_group_id=sp_grp_b, to_group_id=sp_grp_a, updated_at_utc=_T0 + timedelta(minutes=1)
        )
    ).unwrap() == 1
    assert len(await sp_repo.list_by_group(sp_grp_a)) == 2
    assert (
        await sp_repo.tombstone_by_group(
            group_id=sp_grp_a, updated_at_utc=_T0 + timedelta(minutes=2)
        )
    ).unwrap() == 2

    topo_grp = f"ig_grp_topo_{suffix}"
    topo_src = GridTopology.create(
        service_point_code=sp_code,
        substation_id="SUB-E10",
        feeder_id="FDR-E10",
        transformer_id="TX-E10",
        phase_configuration=PhaseConfiguration.ABC,
        group_id=topo_grp,
        source_connection_id=sap.id,
        external_entity_id=f"GIS-TOPO-{suffix}",
        is_primary=True,
        updated_at_utc=_T0,
    ).unwrap()
    topo_dst = GridTopology.create(
        service_point_code=sp_code,
        substation_id="SUB-E10",
        feeder_id="FDR-E10",
        transformer_id="TX-E10",
        phase_configuration=PhaseConfiguration.ABC,
        group_id=topo_grp,
        source_connection_id=oms.id,
        external_entity_id=f"OMS-TOPO-{suffix}",
        is_primary=False,
        updated_at_utc=_T0,
    ).unwrap()
    assert (await topo_repo.upsert(topo_src)).is_ok
    assert (await topo_repo.upsert(topo_dst)).is_ok
    assert len(await topo_repo.list_by_group(topo_grp)) == 2
    assert (
        await topo_repo.tombstone_by_group(
            group_id=topo_grp, updated_at_utc=_T0 + timedelta(minutes=3)
        )
    ).unwrap() == 2
    assert all(
        r.record_lifecycle_state is EntityRecordLifecycleState.DELETED
        for r in await topo_repo.list_by_group(topo_grp)
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_multi_app_joins_prevent_cartesian_fanout(db_session: AsyncSession) -> None:
    """Verify VEE snapshots, outage topology join, and ops_read pick single ACTIVE primary row."""
    suffix = uuid4().hex[:8]
    sap, oms = await _seed_two_connections(db_session, suffix)
    sp_repo = SqlAlchemyServicePointRepository(db_session)
    topo_repo = SqlAlchemyGridTopologyRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    ops_repo = SqlAlchemyOpsReadRepository(db_session)

    sp_code = f"SP-JOIN-{suffix}"
    serial = f"MTR-JOIN-{suffix}"

    # Seed 2 ACTIVE per-app ServicePoints + 1 DELETED ServicePoint for same sp_code
    for conn_id, ext_id, premise_code, is_primary, state in (
        (
            sap.id,
            f"SAP-SP-{suffix}",
            f"PRM-PRIMARY-{suffix}",
            True,
            EntityRecordLifecycleState.ACTIVE,
        ),
        (
            oms.id,
            f"OMS-SP-{suffix}",
            f"PRM-SECONDARY-{suffix}",
            False,
            EntityRecordLifecycleState.ACTIVE,
        ),
        (
            oms.id,
            f"OMS-SP-DEL-{suffix}",
            f"PRM-DEL-{suffix}",
            False,
            EntityRecordLifecycleState.DELETED,
        ),
    ):
        assert (
            await sp_repo.upsert(
                ServicePoint.create(
                    service_point_code=sp_code,
                    premise_code=premise_code,
                    commodity_type=CommodityType.ELECTRIC,
                    lifecycle_status=ServicePointLifecycleStatus.ENERGIZED,
                    group_id=f"ig_grp_j_{suffix}",
                    source_connection_id=conn_id,
                    external_entity_id=ext_id,
                    is_primary=is_primary,
                    record_lifecycle_state=state,
                    updated_at_utc=_T0,
                ).unwrap()
            )
        ).is_ok

    # Seed 2 ACTIVE per-app GridTopologies + 1 DELETED GridTopology for same sp_code
    for conn_id, ext_id, feeder, is_primary, state in (
        (sap.id, f"GIS-TP-{suffix}", "FDR-PRIMARY", True, EntityRecordLifecycleState.ACTIVE),
        (oms.id, f"OMS-TP-{suffix}", "FDR-SECONDARY", False, EntityRecordLifecycleState.ACTIVE),
        (oms.id, f"OMS-TP-DEL-{suffix}", "FDR-DELETED", False, EntityRecordLifecycleState.DELETED),
    ):
        assert (
            await topo_repo.upsert(
                GridTopology.create(
                    service_point_code=sp_code,
                    substation_id="SUB-JOIN",
                    feeder_id=feeder,
                    transformer_id="TX-JOIN",
                    group_id=f"ig_grp_jt_{suffix}",
                    source_connection_id=conn_id,
                    external_entity_id=ext_id,
                    is_primary=is_primary,
                    record_lifecycle_state=state,
                    updated_at_utc=_T0,
                ).unwrap()
            )
        ).is_ok

    assert (
        await meter_repo.upsert_scd2(
            MeterAsset.create(
                meter_serial=serial,
                service_point_code=sp_code,
                iana_timezone="UTC",
                effective_from_utc=_T0,
                multiplier=Decimal("1"),
                lifecycle_status=MeterLifecycleStatus.ENERGIZED,
                group_id=f"ig_grp_jm_{suffix}",
                source_connection_id=sap.id,
                external_entity_id=f"SAP-M-{suffix}",
                is_primary=True,
                updated_at_utc=_T0,
            ).unwrap()
        )
    ).is_ok

    # Must produce EXACTLY 1 VEE snapshot (zero 3x3 Cartesian fanout) from ACTIVE primary rows
    snaps = await meter_repo.list_vee_snapshots_by_serials((serial,))
    assert len(snaps) == 1
    assert snaps[0].premise_code == f"PRM-PRIMARY-{suffix}"
    assert snaps[0].feeder_id == "FDR-PRIMARY"

    # Outage topology join must return the ACTIVE primary GIS feeder
    topo_map = await meter_repo.get_current_topology_by_serials((serial,))
    assert topo_map[serial].feeder_id == "FDR-PRIMARY"

    # ops_read point and batch lookups must deterministically return ACTIVE primary row
    ops_sp = await ops_repo.get_service_point_by_id_or_code(sp_code)
    assert ops_sp is not None and ops_sp.premise_code == f"PRM-PRIMARY-{suffix}"
    ops_topo = await ops_repo.get_grid_topology_by_id_or_sp_code(sp_code)
    assert ops_topo is not None and ops_topo.feeder_id == "FDR-PRIMARY"
    ops_batch = await ops_repo.get_grid_topology_by_sp_codes((sp_code,))
    assert ops_batch[sp_code].feeder_id == "FDR-PRIMARY"
