"""Zero-monkeypatch unit tests for CIM master-data & order DatabaseProvider repositories."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from database import DatabaseProvider
from energy.data.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConsumerRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.domain.models import (
    BatchManifest,
    CommodityType,
    Consumer,
    GridTopology,
    MeterHesBinding,
    PhaseConfiguration,
    Premise,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    ServicePoint,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)

from ...in_memory_cim_repos import (
    InMemoryGridTopologyRepo,
    InMemoryPremiseRepo,
    InMemoryServicePointRepo,
)
from ...in_memory_consumer_repo import InMemoryConsumerRepo
from ..use_cases.workflows._fakes import (
    InMemoryMeterHesBindingRepo,
    InMemoryServiceOrderRepo,
    InMemoryWorkOrderRepo,
)
from ._db_provider_stubs import StubBatchManifestRepo, StubSessionProvider

_NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cim_location_provider_repositories_delegate_all_sync_ops() -> None:
    stub = StubSessionProvider()
    provider = cast("DatabaseProvider", stub)

    c_backing = InMemoryConsumerRepo()
    c_repo = DatabaseProviderConsumerRepository(provider, repo_factory=lambda _s: c_backing)
    consumer = Consumer.create(
        account_number="ACC-DP-1",
        full_name="Ada Lovelace",
        group_id="ig_grp_c1",
        source_connection_id="conn_sap",
        external_entity_id="SAP-C-1",
        is_primary=True,
        updated_at_utc=_NOW,
    ).unwrap()
    assert (await c_repo.upsert(consumer)).is_ok
    assert await c_repo.get_by_id(consumer.id) == consumer
    assert await c_repo.get_by_account_number("ACC-DP-1") == consumer
    assert "ACC-DP-1" in await c_repo.get_by_account_numbers(["ACC-DP-1"])
    assert (
        await c_repo.get_by_connection_external(
            connection_id="conn_sap", external_entity_id="SAP-C-1"
        )
        == consumer
    )
    assert len(await c_repo.list_by_group("ig_grp_c1")) == 1
    assert len(await c_repo.list_primary_page(limit=10)) == 1
    assert (
        await c_repo.reassign_group(
            from_group_id="ig_grp_c1", to_group_id="ig_grp_c2", updated_at_utc=_NOW
        )
    ).unwrap() == 1
    assert (
        await c_repo.tombstone_by_group(group_id="ig_grp_c2", updated_at_utc=_NOW)
    ).unwrap() == 1

    p_backing = InMemoryPremiseRepo()
    p_repo = DatabaseProviderPremiseRepository(provider, repo_factory=lambda _s: p_backing)
    premise = Premise.create(
        premise_code="PRM-DP-1",
        city="Austin",
        group_id="ig_grp_p1",
        source_connection_id="conn_sap",
        external_entity_id="SAP-P-1",
        is_primary=True,
        updated_at_utc=_NOW,
    ).unwrap()
    assert (await p_repo.upsert(premise)).is_ok
    assert await p_repo.get_by_id(premise.id) == premise
    assert await p_repo.get_by_code("PRM-DP-1") == premise
    assert (
        await p_repo.get_by_connection_external(
            connection_id="conn_sap", external_entity_id="SAP-P-1"
        )
        == premise
    )
    assert len(await p_repo.list_by_group("ig_grp_p1")) == 1
    assert len(await p_repo.list_primary_page(limit=10)) == 1
    assert (
        await p_repo.reassign_group(
            from_group_id="ig_grp_p1", to_group_id="ig_grp_p2", updated_at_utc=_NOW
        )
    ).unwrap() == 1
    assert (
        await p_repo.tombstone_by_group(group_id="ig_grp_p2", updated_at_utc=_NOW)
    ).unwrap() == 1

    sp_backing = InMemoryServicePointRepo()
    sp_repo = DatabaseProviderServicePointRepository(provider, repo_factory=lambda _s: sp_backing)
    sp = ServicePoint.create(
        service_point_code="SP-DP-1",
        premise_code="PRM-DP-1",
        commodity_type=CommodityType.ELECTRIC,
        group_id="ig_grp_sp1",
        source_connection_id="conn_sap",
        external_entity_id="SAP-SP-1",
        is_primary=True,
        updated_at_utc=_NOW,
    ).unwrap()
    assert (await sp_repo.upsert(sp)).is_ok
    assert await sp_repo.get_by_id(sp.id) == sp
    assert await sp_repo.get_by_code("SP-DP-1") == sp
    assert "SP-DP-1" in await sp_repo.get_by_codes(["SP-DP-1"])
    assert (
        await sp_repo.get_by_connection_external(
            connection_id="conn_sap", external_entity_id="SAP-SP-1"
        )
        == sp
    )
    assert len(await sp_repo.list_by_group("ig_grp_sp1")) == 1
    assert len(await sp_repo.list_primary_page(limit=10)) == 1
    assert (
        await sp_repo.reassign_group(
            from_group_id="ig_grp_sp1", to_group_id="ig_grp_sp2", updated_at_utc=_NOW
        )
    ).unwrap() == 1
    assert (
        await sp_repo.tombstone_by_group(group_id="ig_grp_sp2", updated_at_utc=_NOW)
    ).unwrap() == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_topology_binding_orders_provider_repositories_delegate() -> None:
    stub = StubSessionProvider()
    provider = cast("DatabaseProvider", stub)

    t_backing = InMemoryGridTopologyRepo()
    t_repo = DatabaseProviderGridTopologyRepository(provider, repo_factory=lambda _s: t_backing)
    topo = GridTopology.create(
        service_point_code="SP-DP-2",
        substation_id="SUB-1",
        feeder_id="FDR-1",
        phase_configuration=PhaseConfiguration.ABC,
        group_id="ig_grp_t1",
        source_connection_id="conn_esri",
        external_entity_id="GIS-T-1",
        is_primary=True,
        updated_at_utc=_NOW,
    ).unwrap()
    assert (await t_repo.upsert(topo)).is_ok
    assert await t_repo.get_by_service_point_code("SP-DP-2") == topo
    assert (
        await t_repo.get_by_connection_external(
            connection_id="conn_esri", external_entity_id="GIS-T-1"
        )
        == topo
    )
    assert len(await t_repo.list_by_group("ig_grp_t1")) == 1
    assert len(await t_repo.list_primary_page(limit=10)) == 1
    assert (
        await t_repo.reassign_group(
            from_group_id="ig_grp_t1", to_group_id="ig_grp_t2", updated_at_utc=_NOW
        )
    ).unwrap() == 1
    assert (
        await t_repo.tombstone_by_group(group_id="ig_grp_t2", updated_at_utc=_NOW)
    ).unwrap() == 1

    b_backing = InMemoryMeterHesBindingRepo()
    b_repo = DatabaseProviderMeterHesBindingRepository(provider, repo_factory=lambda _s: b_backing)
    binding = MeterHesBinding.create(
        meter_serial="MTR-DP-B1",
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        hes_device_id="DEV-1",
    ).unwrap()
    assert (await b_repo.upsert(binding)).is_ok
    assert await b_repo.get_by_serial("MTR-DP-B1") == binding
    assert "MTR-DP-B1" in await b_repo.get_by_serials(["MTR-DP-B1"])
    assert len(await b_repo.list_by_hes("itron", "itron-1", limit=10)) == 1

    so_backing = InMemoryServiceOrderRepo()
    so_repo = DatabaseProviderServiceOrderRepository(provider, repo_factory=lambda _s: so_backing)
    so = ServiceOrder.create(
        external_order_id="SO-DP-1",
        service_point_id="SP-DP-2",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=_NOW,
        updated_at_utc=_NOW,
    ).unwrap()
    assert (await so_repo.upsert(so)).is_ok
    assert await so_repo.get_by_id(so.id) == so
    assert await so_repo.get_by_external_id("SO-DP-1") == so

    wo_backing = InMemoryWorkOrderRepo()
    wo_repo = DatabaseProviderWorkOrderRepository(provider, repo_factory=lambda _s: wo_backing)
    wo = WorkOrder.create(
        external_work_order_id="WO-DP-1",
        service_point_id="SP-DP-2",
        work_type="INSPECTION",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.NORMAL,
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    ).unwrap()
    assert (await wo_repo.upsert(wo)).is_ok
    assert await wo_repo.get_by_id(wo.id) == wo
    assert await wo_repo.get_by_external_id("WO-DP-1") == wo

    bm_backing = StubBatchManifestRepo()
    bm_repo = DatabaseProviderBatchManifestRepository(provider, repo_factory=lambda _s: bm_backing)
    bm = BatchManifest.received(
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        bronze_uri="memory://bronze/b1.csv",
        bronze_sha256="a" * 64,
        bronze_bytes=128,
        raw_row_count=10,
        received_at_utc=_NOW,
    ).unwrap()
    assert (await bm_repo.save(bm)).is_ok
    assert await bm_repo.get_by_id(bm.id) == bm
    assert await bm_repo.get_by_bronze_sha256("a" * 64) == bm
