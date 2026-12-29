"""Unit tests for GridTwin living multi-entity mutation builders and component ticks."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from gridtwin.domain.entities import FleetScale
from gridtwin.systems.cis.sap_isu.server import SapIsuCisComponent
from gridtwin.systems.common.http_parsing import IdempotencyTracker
from gridtwin.systems.common.living_mutations import (
    build_cis_onboarding_bundle,
    build_eam_meter_asset_mutation,
)
from gridtwin.systems.eam.maximo.server import MaximoEamComponent
from gridtwin.world import UtilityAssetRegistry

_FIXED_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


@pytest.mark.unit
def test_cis_onboarding_bundle_preserves_referential_keys() -> None:
    consumer, premise, sp = build_cis_onboarding_bundle(
        tick_seq=7,
        idx=0,
        iso_ts=_FIXED_NOW.isoformat(),
    )
    assert consumer["account_number"] == "ACCT-SIM-T00007-0001"
    assert premise["premise_code"] == "PREM-SIM-T00007-0001"
    assert sp["service_point_code"] == "SP-SIM-T00007-0001"
    assert sp["premise_code"] == premise["premise_code"]
    assert sp["account_number"] == consumer["account_number"]
    assert consumer["consumer_type"] == "RESIDENTIAL"
    assert sp["voltage_level"] == "240V"


@pytest.mark.unit
def test_cis_onboarding_bundle_marks_every_fifth_record_commercial() -> None:
    consumer, premise, sp = build_cis_onboarding_bundle(
        tick_seq=5,
        idx=0,
        iso_ts=_FIXED_NOW.isoformat(),
    )
    assert consumer["consumer_type"] == "COMMERCIAL"
    assert premise["premise_type"] == "COMMERCIAL"
    assert sp["voltage_level"] == "480V"


@pytest.mark.unit
def test_eam_meter_asset_mutation_alternates_vendors_deterministically() -> None:
    even_meter = build_eam_meter_asset_mutation(
        tick_seq=2,
        idx=0,
        sp_code="SP-00001",
        iso_ts=_FIXED_NOW.isoformat(),
    )
    odd_meter = build_eam_meter_asset_mutation(
        tick_seq=2,
        idx=1,
        sp_code="SP-00002",
        iso_ts=_FIXED_NOW.isoformat(),
    )
    assert even_meter["meter_serial"] == "MTR-SIM-T00002-0001"
    assert even_meter["manufacturer"] == "ZONOS"
    assert even_meter["service_point_code"] == "SP-00001"
    assert odd_meter["manufacturer"] == "Landis+Gyr"
    assert odd_meter["service_point_code"] == "SP-00002"


def _entity_count(registry: UtilityAssetRegistry, entity_name: str) -> int:
    return len(registry.slice_entity(entity_name, page_size=1_000).unwrap().records)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sap_isu_tick_mutates_all_four_cis_entities() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42, base_time_utc=_FIXED_NOW)
    entities = ("Consumers", "Premises", "ServicePoints", "ServiceOrders")
    before = {name: _entity_count(registry, name) for name in entities}
    sap = SapIsuCisComponent(registry=registry)

    res = await sap.emit_tick(now_utc=_FIXED_NOW)
    assert res.is_ok
    tick_out = res.unwrap()
    assert tick_out.emitted_count > 0

    for entity_name in entities:
        assert _entity_count(registry, entity_name) - before[entity_name] == tick_out.emitted_count


@pytest.mark.unit
@pytest.mark.asyncio
async def test_maximo_eam_tick_mutates_meter_assets_with_work_orders() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42, base_time_utc=_FIXED_NOW)
    entities = ("MeterAssets", "WorkOrders")
    before = {name: _entity_count(registry, name) for name in entities}
    maximo = MaximoEamComponent(registry=registry)

    res = await maximo.emit_tick(now_utc=_FIXED_NOW)
    assert res.is_ok
    tick_out = res.unwrap()
    assert tick_out.emitted_count > 0

    for entity_name in entities:
        assert _entity_count(registry, entity_name) - before[entity_name] == tick_out.emitted_count


@pytest.mark.unit
@pytest.mark.asyncio
async def test_idempotency_tracker_namespace_prevents_restart_collisions() -> None:
    first_boot = IdempotencyTracker(id_namespace="BOOT0001")
    second_boot = IdempotencyTracker(id_namespace="BOOT0002")

    r1 = await first_boot.reserve(idempotency_key="so-key-1", prefix="SAP-SO")
    r2 = await second_boot.reserve(idempotency_key="so-key-2", prefix="SAP-SO")
    assert r1.ack_id == "SAP-SO-BOOT0001-000001"
    assert r2.ack_id == "SAP-SO-BOOT0002-000001"
    assert r1.ack_id != r2.ack_id


@pytest.mark.unit
def test_idempotency_tracker_rejects_unsafe_namespace() -> None:
    with pytest.raises(ValueError, match="id_namespace"):
        IdempotencyTracker(id_namespace="bad/ns'")
