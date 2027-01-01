"""Unit tests for PremiseSyncAdapter PII masking, coordinate validation, and group ops."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.domain.models import EnergyEntity, EntityRecordLifecycleState
from energy.use_cases.premise_sync.adapter import PremiseSyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand, EntitySyncOutboundIntent, PiiMaskers

from ..workflows._fakes import InMemoryPremiseRepo

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_premise_adapter_masks_pii_fields_on_serialize() -> None:
    repo = InMemoryPremiseRepo()
    adapter = PremiseSyncAdapter(repo)
    assert adapter.entity_type == EnergyEntity.PREMISE.value
    assert adapter.natural_key_field == "premise_code"
    assert adapter.contains_pii is True
    assert adapter.extract_parent_ref({"premise_code": "PRM-100"}) is None

    cmd = EntityCrudInboundCommand(
        entity_type=EnergyEntity.PREMISE.value,
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="Premise",
        external_id="SAP-PRM-100",
        natural_key="PRM-100",
        operation=GemOperation.CREATE,
        payload={
            "premise_code": "PRM-100",
            "street_address": "742 Evergreen Terrace",
            "city": "Springfield",
            "state_region": "IL",
            "postal_code": "62704",
            "country_code": "US",
            "premise_type": "RESIDENTIAL",
            "latitude": "39.781721",
            "longitude": "-89.650148",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_prm_1",
        is_primary=True,
    )
    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_prm_1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert saved.natural_key == "PRM-100"
    assert saved.parent_ref is None
    assert await adapter.find_group_id_by_natural_key("PRM-100") == "ig_grp_prm_1"

    masked_row = adapter.serialize_app_row(saved, masked=True)
    assert masked_row.fields["street_address"] == "***"
    assert masked_row.fields["latitude"] == "***"
    assert masked_row.fields["longitude"] == "***"
    assert masked_row.fields["city"] == "Springfield"

    maskers = PiiMaskers(
        mask_name=lambda v: "***",
        mask_email=lambda v: "***" if v else None,
        mask_phone=lambda v: "***" if v else None,
        mask_address=lambda v: "*** Evergreen Terrace" if v else None,
    )
    masked_with_cb = adapter.serialize_app_row(saved, masked=True, maskers=maskers)
    assert masked_with_cb.fields["street_address"] == "*** Evergreen Terrace"
    assert masked_with_cb.fields["latitude"] == "***"
    assert masked_with_cb.fields["longitude"] == "***"

    clear_row = adapter.serialize_app_row(saved, masked=False)
    assert clear_row.fields["street_address"] == "742 Evergreen Terrace"
    assert clear_row.fields["latitude"] == "39.781721"
    assert clear_row.fields["longitude"] == "-89.650148"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_premise_adapter_rejects_non_numeric_coordinates() -> None:
    adapter = PremiseSyncAdapter(InMemoryPremiseRepo())
    cmd = EntityCrudInboundCommand(
        entity_type=EnergyEntity.PREMISE.value,
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="Premise",
        external_id="SAP-PRM-BAD",
        natural_key="PRM-BAD",
        operation=GemOperation.CREATE,
        payload={"premise_code": "PRM-BAD", "latitude": "not-a-number"},
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_prm_bad",
    )
    projected = adapter.project_inbound_fields(cmd)
    assert projected.is_err
    assert projected.unwrap_err().code == "INVALID_COORDINATES"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_premise_adapter_outbound_upsert_tombstone_reassign() -> None:
    repo = InMemoryPremiseRepo()
    adapter = PremiseSyncAdapter(repo)
    intent = EntitySyncOutboundIntent.create(
        intent_id="ig_int_prm_1",
        route_id="ig_rte_prm_1",
        origin_trace_id="ig_trc_prm_out",
        projected_hash="hash_prm_1",
        entity_type=EnergyEntity.PREMISE.value,
        group_id="ig_grp_prm_old",
        natural_key="PRM-200",
        operation=GemOperation.CREATE,
        source_connection_id="conn_sap",
        target_connection_id="conn_mdm",
        target_app_slug="oracle_mdm",
        target_external_entity="Premise",
        target_external_id=None,
        canonical_fields={
            "premise_code": "PRM-200",
            "street_address": "10 Main St",
            "city": "Austin",
        },
        source_updated_at_utc=_NOW,
    )
    saved = (
        await adapter.upsert_outbound_target(
            intent, target_external_id="MDM-PRM-200", existing_id=None, now_utc=_NOW
        )
    ).unwrap()
    assert saved.is_primary is False
    assert (
        await adapter.get_by_connection_external(
            connection_id="conn_mdm", external_id="MDM-PRM-200"
        )
    ) is not None

    moved = (
        await adapter.reassign_group(
            from_group_id="ig_grp_prm_old",
            to_group_id="ig_grp_prm_new",
            now_utc=_NOW + timedelta(seconds=5),
        )
    ).unwrap()
    assert moved == 1
    assert len(await adapter.list_by_group("ig_grp_prm_new")) == 1

    deleted = (
        await adapter.tombstone_by_group(
            group_id="ig_grp_prm_new", now_utc=_NOW + timedelta(seconds=10)
        )
    ).unwrap()
    assert deleted == 1
    rows = await adapter.list_by_group("ig_grp_prm_new")
    assert rows[0].record_lifecycle_state == EntityRecordLifecycleState.DELETED.value
