"""Focused SRP unit tests for declarative Energy EntityTableSpecs, PII maskers, and row serialization."""

from __future__ import annotations

from dataclasses import asdict
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from energy.domain.entity_specs import (
    CONSUMERS_SPEC,
    ENERGY_ENTITY_TABLE_SPECS,
    GRID_TOPOLOGY_SPEC,
    METER_ASSETS_SPEC,
    METER_HES_BINDINGS_SPEC,
    PREMISES_SPEC,
    SERVICE_ORDERS_SPEC,
    SERVICE_POINTS_SPEC,
    WORK_ORDERS_SPEC,
)
from energy.domain.models import (
    CommodityType,
    Consumer,
    ConsumerType,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    MeterLifecycleStatus,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    ServicePoint,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from http_api import (
    PiiVisibilityMode,
    PlatformEntityCatalogService,
    mask_address,
    mask_email,
    mask_name,
    mask_phone,
    serialize_entity_row,
    to_json_scalar,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
def test_data_explorer_resolves_entity_specs() -> None:
    service = PlatformEntityCatalogService(specs=ENERGY_ENTITY_TABLE_SPECS)
    assert service.resolve_entity_descriptor("consumers") is not None
    assert service.resolve_entity_descriptor("CONSUMERS") is not None
    assert service.resolve_entity_descriptor("unknown_key") is None


@pytest.mark.unit
def test_data_explorer_masks_pii_scalars() -> None:
    assert mask_name("   ") == "***"
    assert mask_email("invalid-email") == "***"
    assert mask_email("a@example.com") == "a***@example.com"
    assert mask_phone("12") == "***-***-***"
    assert mask_address("Main") == "***"
    assert mask_address("100 Oak Ave") == "*** Oak Ave"


@pytest.mark.unit
def test_data_explorer_converts_scalars_to_json() -> None:
    assert to_json_scalar(date(2026, 6, 1)) == "2026-06-01"
    assert to_json_scalar(datetime(2026, 6, 1, 12, 0)) == "2026-06-01T12:00:00+00:00"
    assert to_json_scalar(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)) == "2026-06-01T12:00:00+00:00"
    assert to_json_scalar(Decimal("42.5")) == 42.5
    fallback = to_json_scalar(object())
    assert isinstance(fallback, str) and fallback.startswith("<object")


@pytest.mark.unit
def test_detail_serializers_cover_all_canonical_entity_types() -> None:
    consumer = Consumer.create(
        account_number="ACC-1",
        full_name="Jane Doe",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id="ig_con_c",
    ).unwrap()
    premise = Premise.create(
        premise_code="PRM-1",
        street_address="100 Main St",
        premise_type=PremiseType.RESIDENTIAL,
        latitude=Decimal("30.1"),
        longitude=Decimal("-97.7"),
        source_connection_id="ig_con_p",
    ).unwrap()
    sp = ServicePoint.create(
        service_point_code="SP-1",
        premise_code="PRM-1",
        commodity_type=CommodityType.ELECTRIC,
        source_connection_id="ig_con_sp",
    ).unwrap()
    meter = MeterAsset(
        id="ig_mtr_1",
        meter_serial="MTR-1",
        iana_timezone="America/Chicago",
        effective_from_utc=_NOW,
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        source_connection_id="ig_con_m",
    )
    binding = MeterHesBinding.create(
        meter_serial="MTR-1",
        hes_vendor="itron",
        hes_endpoint_key="ep-1",
        hes_device_id="dev-1",
        source_connection_id="ig_con_b",
    ).unwrap()
    topo = GridTopology.create(
        service_point_code="SP-1",
        phase_configuration=PhaseConfiguration.A,
        source_connection_id="ig_con_t",
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=_NOW,
        source_connection_id="ig_con_so",
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="INSPECT",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.NORMAL,
        created_at_utc=_NOW,
        source_connection_id="ig_con_wo",
    ).unwrap()

    cases = (
        (CONSUMERS_SPEC, asdict(consumer), "ig_con_c"),
        (PREMISES_SPEC, asdict(premise), "ig_con_p"),
        (SERVICE_POINTS_SPEC, asdict(sp), "ig_con_sp"),
        (METER_ASSETS_SPEC, asdict(meter), "ig_con_m"),
        (METER_HES_BINDINGS_SPEC, asdict(binding), "ig_con_b"),
        (GRID_TOPOLOGY_SPEC, asdict(topo), "ig_con_t"),
        (SERVICE_ORDERS_SPEC, asdict(so), "ig_con_so"),
        (WORK_ORDERS_SPEC, asdict(wo), "ig_con_wo"),
    )
    for spec, raw, expected_conn in cases:
        masked = serialize_entity_row(raw, spec, visibility_mode=PiiVisibilityMode.MASKED)
        assert masked["source_connection_id"] == expected_conn
        assert len(masked) >= len(spec.columns)
    masked_consumer = serialize_entity_row(
        asdict(consumer), CONSUMERS_SPEC, visibility_mode=PiiVisibilityMode.MASKED
    )
    assert masked_consumer["full_name"] == "J*** D***"
    masked_premise = serialize_entity_row(
        asdict(premise), PREMISES_SPEC, visibility_mode=PiiVisibilityMode.MASKED
    )
    assert masked_premise["street_address"] == "*** Main St"
    assert masked_premise["latitude"] is None
    assert masked_premise["longitude"] is None
