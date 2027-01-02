"""Pure unit tests for GOLD-Standard GEM domain invariants, tombstones, and 1-to-Many grouping."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from entity_map import (
    ConflictPolicy,
    ConflictResolutionDecision,
    GemLifecycleState,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    apply_gem_reassignment,
    evaluate_sync_conflict,
    gem_entry_to_domain,
    gem_entry_to_record,
    validate_gem_upsert,
)
from entity_map.testing import InMemoryGlobalEntityMapRepository

_NOW = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)
_SHA_1 = "a" * 64
_SHA_2 = "b" * 64


@pytest.mark.unit
def test_gem_entry_create_rejects_overlong_entity_type() -> None:
    too_long = GlobalEntityMapEntry.create(
        entity_type="E" * 65,
        canonical_row_id="ig_con_1",
        connection_id="conn_sap",
        external_system="sap_isu",
        external_entity="ContractAccount",
        external_id="CA-100234",
        now_utc=_NOW,
    )
    assert too_long.is_err
    assert too_long.unwrap_err().code == "INVALID_GEM_MAPPING"


@pytest.mark.unit
def test_gem_entry_allocates_prefixed_ids_with_normalized_keys() -> None:
    entry = GlobalEntityMapEntry.create(
        entity_type="consumer",
        canonical_row_id="ig_con_1",
        connection_id="conn_sap",
        external_system="SAP_ISU",
        external_entity="ContractAccount",
        external_id="CA-100234",
        natural_key="CA-100234",
        is_origin=True,
        now_utc=_NOW,
        last_synced_hash=_SHA_1,
        last_synced_at_utc=_NOW,
        entry_id="   ",
    ).unwrap()
    assert entry.id.startswith("ig_gem_")
    assert entry.group_id.startswith("ig_grp_")
    assert entry.entity_type == "CONSUMER"
    assert entry.external_system == "sap_isu"
    assert entry.external_entity == "ContractAccount"
    assert entry.lifecycle_state is GemLifecycleState.ACTIVE


@pytest.mark.unit
def test_gem_entry_blocks_resurrection_after_tombstone() -> None:
    initial = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        canonical_row_id="ig_con_1",
        connection_id="conn_portal",
        external_system="consumer_portal",
        external_entity="User",
        external_id="PORTAL-U-42",
        now_utc=_NOW,
    ).unwrap()
    tombstoned = initial.with_tombstone(
        deleted_at_utc=_NOW + timedelta(minutes=1),
        trace_id="ig_trc_del_1",
    ).unwrap()
    assert tombstoned.lifecycle_state is GemLifecycleState.DELETED
    assert tombstoned.deleted_at_utc == _NOW + timedelta(minutes=1)

    late_update = tombstoned.with_sync_state(
        synced_hash=_SHA_2,
        synced_at_utc=_NOW + timedelta(minutes=2),
        operation=GemOperation.UPDATE,
    )
    assert late_update.is_err
    assert late_update.unwrap_err().code == "GEM_TOMBSTONED_RESURRECTION_BLOCKED"

    record = gem_entry_to_record(tombstoned)
    active_retry = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        canonical_row_id="ig_con_1",
        connection_id="conn_portal",
        external_system="consumer_portal",
        external_entity="User",
        external_id="PORTAL-U-42",
        now_utc=_NOW + timedelta(minutes=3),
    ).unwrap()
    err = validate_gem_upsert(record, active_retry)
    assert err is not None
    assert err.code == "GEM_TOMBSTONED_RESURRECTION_BLOCKED"


@pytest.mark.unit
def test_gem_entry_records_sync_failure_then_recovers_on_sync_state() -> None:
    initial = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        canonical_row_id="ig_con_3",
        connection_id="conn_oms",
        external_system="oms",
        external_entity="Customer",
        external_id="OMS-C-881",
        now_utc=_NOW,
    ).unwrap()
    failed = initial.with_sync_failure(
        error_code="TARGET_503",
        error_summary="OMS temporarily unavailable",
        failed_at_utc=_NOW + timedelta(seconds=10),
        trace_id="ig_trc_205",
    ).unwrap()
    assert failed.sync_status is GemSyncStatus.FAILED
    assert failed.last_error_code == "TARGET_503"
    assert failed.last_trace_id == "ig_trc_205"

    recovered = failed.with_sync_state(
        synced_hash=_SHA_2,
        synced_at_utc=_NOW + timedelta(seconds=30),
        trace_id="ig_trc_206",
    ).unwrap()
    assert recovered.sync_status is GemSyncStatus.SYNCED
    assert recovered.last_error_code is None
    assert recovered.last_error_summary is None


@pytest.mark.unit
def test_gem_entry_supports_explicit_external_id_reassignment() -> None:
    initial = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        canonical_row_id="ig_con_1",
        connection_id="conn_sap",
        external_system="sap_isu",
        external_entity="ContractAccount",
        external_id="CA-100234",
        now_utc=_NOW,
        last_synced_hash=_SHA_1,
        last_synced_at_utc=_NOW,
    ).unwrap()
    record = gem_entry_to_record(initial)
    reassigned = initial.with_reassigned_external_id(
        new_external_id="CA-100999",
        updated_at_utc=_NOW + timedelta(minutes=2),
    ).unwrap()
    apply_gem_reassignment(record, reassigned)
    domain_after = gem_entry_to_domain(record)
    assert domain_after.external_id == "CA-100999"
    assert domain_after.last_synced_hash is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_gem_repository_supports_one_to_many_group_merge() -> None:
    repo = InMemoryGlobalEntityMapRepository()
    sap_row = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        group_id="ig_grp_1",
        canonical_row_id="ig_con_sap_1",
        connection_id="conn_sap",
        external_system="sap_isu",
        external_entity="ContractAccount",
        external_id="CA-100234",
        natural_key="CA-100234",
        is_origin=True,
        now_utc=_NOW,
    ).unwrap()
    mdm_a = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        group_id="ig_grp_1",
        canonical_row_id="ig_con_mdm_1a",
        connection_id="conn_mdm",
        external_system="oracle_mdm",
        external_entity="Account",
        external_id="MDM-ACC-5001",
        natural_key="CA-100234",
        now_utc=_NOW,
    ).unwrap()
    mdm_b = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        group_id="ig_grp_1",
        canonical_row_id="ig_con_mdm_1b",
        connection_id="conn_mdm",
        external_system="oracle_mdm",
        external_entity="Account",
        external_id="MDM-ACC-5002",
        natural_key="CA-100234",
        now_utc=_NOW,
    ).unwrap()
    orphan_oms = GlobalEntityMapEntry.create(
        entity_type="CONSUMER",
        group_id="ig_grp_orphan",
        canonical_row_id="ig_con_oms_9",
        connection_id="conn_oms",
        external_system="oms",
        external_entity="Customer",
        external_id="OMS-C-881",
        now_utc=_NOW,
    ).unwrap()
    for row in (sap_row, mdm_a, mdm_b, orphan_oms):
        assert (await repo.upsert(row)).is_ok

    mdm_rows = await repo.list_by_group_for_connection(
        entity_type="CONSUMER", group_id="ig_grp_1", connection_id="conn_mdm"
    )
    assert [r.external_id for r in mdm_rows] == ["MDM-ACC-5001", "MDM-ACC-5002"]

    moved = (
        await repo.merge_groups(
            entity_type="CONSUMER",
            source_group_id="ig_grp_orphan",
            target_group_id="ig_grp_1",
            merged_at_utc=_NOW + timedelta(minutes=5),
            trace_id="ig_trc_merge_1",
        )
    ).unwrap()
    assert moved == 1
    merged_group = await repo.list_by_group(entity_type="CONSUMER", group_id="ig_grp_1")
    assert len(merged_group) == 4


@pytest.mark.unit
def test_field_ownership_protects_non_primary_owned_field_from_primary_overwrite() -> None:
    """Primary app MUST NOT overwrite a field explicitly owned by another app."""
    result = evaluate_sync_conflict(
        policy=ConflictPolicy.FIELD_OWNERSHIP,
        incoming_fields={"tariff_category": "HT-IND", "phone": "+91-9000000000"},
        existing_fields={"tariff_category": "LT-DOM", "phone": "+91-9888877777"},
        incoming_event_at_utc=_NOW,
        existing_event_at_utc=_NOW,
        incoming_is_primary=True,
        field_owners={
            "tariff_category": "ig_con_sap",
            "phone": "ig_con_portal",
        },
        incoming_connection_id="ig_con_sap",
    )
    assert result.decision is ConflictResolutionDecision.APPLY_INCOMING
    assert result.winning_fields["tariff_category"] == "HT-IND"
    assert result.winning_fields["phone"] == "+91-9888877777"
    assert result.conflicting_fields == ("phone",)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_in_memory_gem_list_by_groups_for_connection_batches_lookup() -> None:
    repo = InMemoryGlobalEntityMapRepository()
    for idx in (1, 2, 3):
        entry = GlobalEntityMapEntry.create(
            group_id=f"ig_grp_batch_{idx}",
            entity_type="CONSUMER",
            canonical_row_id=f"ig_cns_{idx}",
            connection_id="ig_con_portal",
            external_system="consumer_portal",
            external_entity="User",
            external_id=f"PORTAL-{idx}",
            natural_key=f"CA-{idx}",
            now_utc=_NOW,
        ).unwrap()
        await repo.upsert(entry)

    grouped = await repo.list_by_groups_for_connection(
        entity_type="CONSUMER",
        group_ids=("ig_grp_batch_1", "ig_grp_batch_3", "ig_grp_missing"),
        connection_id="ig_con_portal",
    )
    assert set(grouped.keys()) == {"ig_grp_batch_1", "ig_grp_batch_3"}
    assert grouped["ig_grp_batch_1"][0].external_id == "PORTAL-1"
    assert grouped["ig_grp_batch_3"][0].external_id == "PORTAL-3"
