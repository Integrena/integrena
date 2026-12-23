"""Narrow PG16 SAVEPOINT integration tests for metadata-driven orphan quality checks."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories import (
    SqlAlchemyConsumerRepository,
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterHesBindingRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyServicePointRepository,
)
from energy.domain.entity_specs import (
    CONSUMERS_SPEC,
    GRID_TOPOLOGY_SPEC,
    METER_HES_BINDINGS_SPEC,
    PREMISES_SPEC,
    SERVICE_POINTS_SPEC,
)
from energy.domain.models import (
    Consumer,
    ConsumerType,
    EnergyOrphanCheckKey,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServicePoint,
)
from energy.domain.orphan_rules import ENERGY_ORPHAN_CHECK_RULES
from http_api import SqlAlchemyGenericEntityStore

from ._pg_ops_fixtures import SingleSessionProvider


@pytest.mark.narrow_integration
async def test_orphan_quality_checks_lifecycle_pg(
    db_session: AsyncSession,
) -> None:
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    premise_repo = SqlAlchemyPremiseRepository(db_session)
    sp_repo = SqlAlchemyServicePointRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    binding_repo = SqlAlchemyMeterHesBindingRepository(db_session)
    topo_repo = SqlAlchemyGridTopologyRepository(db_session)
    entity_store = SqlAlchemyGenericEntityStore(db_provider=SingleSessionProvider(db_session))

    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    orphan_sp = "SP-ORPHAN-PG-1"
    orphan_serial = "MTR-ORPHAN-PG-1"

    assert (
        await meter_repo.upsert_scd2(
            MeterAsset.create(
                meter_serial=orphan_serial,
                iana_timezone="America/Chicago",
                effective_from_utc=now,
                service_point_code=orphan_sp,
            ).unwrap()
        )
    ).is_ok
    assert (
        await topo_repo.upsert(
            GridTopology.create(
                service_point_code=orphan_sp,
                substation_id="SUB-PG-1",
                feeder_id="FDR-PG-9",
                transformer_id="TX-PG-9",
                phase_configuration=PhaseConfiguration.ABC,
            ).unwrap()
        )
    ).is_ok

    checks_with_orphans = {
        c.check_key: c for c in await entity_store.run_orphan_checks(ENERGY_ORPHAN_CHECK_RULES)
    }
    assert (
        orphan_serial
        in checks_with_orphans[
            EnergyOrphanCheckKey.METER_ASSETS_MISSING_SERVICE_POINT.value
        ].sample_keys
    )
    assert (
        orphan_serial
        in checks_with_orphans[
            EnergyOrphanCheckKey.METER_ASSETS_MISSING_HES_BINDING.value
        ].sample_keys
    )
    assert (
        orphan_sp
        in checks_with_orphans[
            EnergyOrphanCheckKey.GRID_TOPOLOGY_MISSING_SERVICE_POINT.value
        ].sample_keys
    )

    # Link remaining CIM entities by business keys (no cross-entity FKs)
    assert (
        await consumer_repo.upsert(
            Consumer.create(
                account_number="ACC-PG-001",
                full_name="Ada Lovelace",
                consumer_type=ConsumerType.COMMERCIAL,
                email="ada@utility.example",
            ).unwrap()
        )
    ).is_ok
    assert (
        await premise_repo.upsert(
            Premise.create(
                premise_code="PRM-PG-001",
                street_address="100 Grid Way",
                city="Austin",
                postal_code="78701",
                premise_type=PremiseType.COMMERCIAL,
            ).unwrap()
        )
    ).is_ok
    assert (
        await sp_repo.upsert(
            ServicePoint.create(
                service_point_code=orphan_sp,
                premise_code="PRM-PG-001",
                account_number="ACC-PG-001",
                service_class="COM-TOU",
            ).unwrap()
        )
    ).is_ok
    assert (
        await binding_repo.upsert(
            MeterHesBinding.create(
                meter_serial=orphan_serial,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-pg-01",
                hes_device_id="DEV-ORPHAN-PG-1",
            ).unwrap()
        )
    ).is_ok

    for spec, query_val in (
        (CONSUMERS_SPEC, "ACC-PG-001"),
        (PREMISES_SPEC, "PRM-PG-001"),
        (SERVICE_POINTS_SPEC, orphan_sp),
        (METER_HES_BINDINGS_SPEC, orphan_serial),
        (GRID_TOPOLOGY_SPEC, orphan_sp),
    ):
        page = await entity_store.list_rows(
            spec,
            query=query_val,
            connection_id=None,
            status=None,
            extra_filters={},
            limit=50,
            offset=0,
        )
        assert page.total_count == 1

    checks_resolved = {
        c.check_key: c for c in await entity_store.run_orphan_checks(ENERGY_ORPHAN_CHECK_RULES)
    }
    assert (
        orphan_serial
        not in checks_resolved[
            EnergyOrphanCheckKey.METER_ASSETS_MISSING_SERVICE_POINT.value
        ].sample_keys
    )
    assert (
        orphan_serial
        not in checks_resolved[
            EnergyOrphanCheckKey.METER_ASSETS_MISSING_HES_BINDING.value
        ].sample_keys
    )
    assert (
        orphan_sp
        not in checks_resolved[
            EnergyOrphanCheckKey.GRID_TOPOLOGY_MISSING_SERVICE_POINT.value
        ].sample_keys
    )
    assert (
        checks_resolved[EnergyOrphanCheckKey.SERVICE_POINTS_MISSING_PREMISE.value].orphan_count == 0
    )
    assert (
        checks_resolved[EnergyOrphanCheckKey.SERVICE_POINTS_MISSING_CONSUMER.value].orphan_count
        == 0
    )
