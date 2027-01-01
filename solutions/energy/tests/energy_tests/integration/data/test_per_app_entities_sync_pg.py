"""Real PG16 nested-SAVEPOINT tests for per-app MeterAsset, ServiceOrder, and WorkOrder sync."""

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
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)
from energy.domain.models import (
    EntityRecordLifecycleState,
    MeterAsset,
    MeterLifecycleStatus,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)

_T0 = datetime(2027, 1, 1, 10, 0, 0, tzinfo=UTC)


async def _seed_two_connections(
    db_session: AsyncSession, suffix: str
) -> tuple[ConnectionSpec, ConnectionSpec]:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    sap = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"sap-e9-{suffix}",
                name=f"SAP E9 {suffix}",
                category="CIS_ERP",
                vendor="sap_isu",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://sap.e9.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()
    mdm = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug=f"mdm-e9-{suffix}",
                name=f"MDM E9 {suffix}",
                category="MDM",
                vendor="oracle_mdm",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://mdm.e9.local",
                auth_type=ConnectionAuthType.NONE,
                now_utc=_T0,
            ).unwrap()
        )
    ).unwrap()
    return sap, mdm


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_per_app_meter_asset_scd2_tombstone_group_merge(
    db_session: AsyncSession,
) -> None:
    """Verify energy_0009 allows per-app SCD-2 MeterAsset rows, group merge, and safe tombstone."""
    suffix = uuid4().hex[:8]
    sap, mdm = await _seed_two_connections(db_session, suffix)
    repo = SqlAlchemyMeterAssetRepository(db_session)
    serial = f"MTR-PG-{suffix}"
    grp_a = f"ig_grp_ma_{suffix}"
    grp_b = f"ig_grp_mb_{suffix}"

    sap_v1 = MeterAsset.create(
        meter_serial=serial,
        iana_timezone="UTC",
        effective_from_utc=_T0,
        multiplier=Decimal("1"),
        lifecycle_status=MeterLifecycleStatus.INSTALLED,
        group_id=grp_a,
        source_connection_id=sap.id,
        external_entity_id=f"SAP-M-{suffix}",
        is_primary=True,
        updated_at_utc=_T0,
    ).unwrap()
    mdm_v1 = MeterAsset.create(
        meter_serial=serial,
        iana_timezone="UTC",
        effective_from_utc=_T0,
        multiplier=Decimal("1"),
        lifecycle_status=MeterLifecycleStatus.INSTALLED,
        group_id=grp_b,
        source_connection_id=mdm.id,
        external_entity_id=f"MDM-M-{suffix}",
        is_primary=False,
        updated_at_utc=_T0,
    ).unwrap()
    assert (await repo.upsert_scd2(sap_v1)).is_ok
    assert (await repo.upsert_scd2(mdm_v1)).is_ok

    # SCD-2 update on SAP closes SAP v1 without affecting MDM row
    sap_v2 = MeterAsset.create(
        meter_serial=serial,
        iana_timezone="UTC",
        effective_from_utc=_T0 + timedelta(minutes=1),
        multiplier=Decimal("1"),
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        group_id=grp_a,
        source_connection_id=sap.id,
        external_entity_id=f"SAP-M-{suffix}",
        is_primary=True,
        updated_at_utc=_T0 + timedelta(minutes=1),
    ).unwrap()
    assert (await repo.upsert_scd2(sap_v2)).is_ok

    reassigned = await repo.reassign_group(
        from_group_id=grp_b, to_group_id=grp_a, updated_at_utc=_T0 + timedelta(minutes=2)
    )
    assert reassigned.is_ok and reassigned.unwrap() == 1
    group_rows = await repo.list_by_group(grp_a)
    assert len(group_rows) == 2

    # Safe tombstone closes effective_to_utc strictly > effective_from_utc
    tomb = await repo.tombstone_by_group(group_id=grp_a, updated_at_utc=_T0)
    assert tomb.is_ok and tomb.unwrap() == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pg16_per_app_orders_share_natural_key(
    db_session: AsyncSession,
) -> None:
    """Verify energy_0009 per-app partial unique indexes for ServiceOrder & WorkOrder."""
    suffix = uuid4().hex[:8]
    sap, mdm = await _seed_two_connections(db_session, suffix)
    so_repo = SqlAlchemyServiceOrderRepository(db_session)
    wo_repo = SqlAlchemyWorkOrderRepository(db_session)

    so_grp = f"ig_grp_so_{suffix}"
    so_key = f"SO-PG-{suffix}"
    so_sap = ServiceOrder.create(
        external_order_id=so_key,
        service_point_id="SP-PG-1",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=_T0,
        updated_at_utc=_T0,
        group_id=so_grp,
        source_connection_id=sap.id,
        external_entity_id=f"SAP-SO-{suffix}",
        is_primary=True,
    ).unwrap()
    so_mdm = ServiceOrder.create(
        external_order_id=so_key,
        service_point_id="SP-PG-1",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=_T0,
        updated_at_utc=_T0,
        group_id=so_grp,
        source_connection_id=mdm.id,
        external_entity_id=f"MDM-SO-{suffix}",
        is_primary=False,
    ).unwrap()
    assert (await so_repo.upsert(so_sap)).is_ok
    assert (await so_repo.upsert(so_mdm)).is_ok
    assert len(await so_repo.list_by_group(so_grp)) == 2
    so_tomb = await so_repo.tombstone_by_group(
        group_id=so_grp, updated_at_utc=_T0 + timedelta(minutes=1)
    )
    assert so_tomb.is_ok and so_tomb.unwrap() == 2
    assert all(
        r.record_lifecycle_state is EntityRecordLifecycleState.DELETED
        for r in await so_repo.list_by_group(so_grp)
    )

    wo_grp = f"ig_grp_wo_{suffix}"
    wo_key = f"WO-PG-{suffix}"
    wo_sap = WorkOrder.create(
        external_work_order_id=wo_key,
        service_point_id="SP-PG-1",
        work_type="INSPECTION",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.URGENT,
        created_at_utc=_T0,
        updated_at_utc=_T0,
        group_id=wo_grp,
        source_connection_id=sap.id,
        external_entity_id=f"SAP-WO-{suffix}",
        is_primary=True,
    ).unwrap()
    wo_mdm = WorkOrder.create(
        external_work_order_id=wo_key,
        service_point_id="SP-PG-1",
        work_type="INSPECTION",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.URGENT,
        created_at_utc=_T0,
        updated_at_utc=_T0,
        group_id=wo_grp,
        source_connection_id=mdm.id,
        external_entity_id=f"MDM-WO-{suffix}",
        is_primary=False,
    ).unwrap()
    assert (await wo_repo.upsert(wo_sap)).is_ok
    assert (await wo_repo.upsert(wo_mdm)).is_ok
    assert len(await wo_repo.list_by_group(wo_grp)) == 2
    wo_tomb = await wo_repo.tombstone_by_group(
        group_id=wo_grp, updated_at_utc=_T0 + timedelta(minutes=1)
    )
    assert wo_tomb.is_ok and wo_tomb.unwrap() == 2
