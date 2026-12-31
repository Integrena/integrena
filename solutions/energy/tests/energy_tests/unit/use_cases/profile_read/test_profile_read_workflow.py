"""SRP unit tests for ProfileReadActivities, slice metadata, and workflow queue routing."""

from __future__ import annotations

from datetime import timedelta
from typing import cast

import pytest

from energy.domain.models import (
    EnergyEntity,
    MeterAssetRepositoryPort,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadName,
    ProfileReadPriority,
)
from energy.use_cases.profile_read.activities import ProfileReadActivities
from energy.use_cases.profile_read.contracts import (
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    PROFILE_READ_CALLBACK_TRIGGER_NAME,
    PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE,
    PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE,
    PROFILE_READ_WORKFLOW_BY_USE_CASE,
    UNBOUND_VENDOR_BUCKET,
    WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
    ExecuteProfileChunkInput,
    FinalizeProfileBatchInput,
    LoadDueProfileChunkInput,
)
from energy.use_cases.profile_read.ports import HesProfileReadResult
from energy.use_cases.profile_read.slice import PROFILE_READ_SLICE
from energy.use_cases.profile_read.workflow import _egress_queue_for_vendor
from seedwork import ConnectionProtocol, Result
from temporal.contracts import WorkflowTaskQueue
from temporal.registry import ACTIVITY_TIERS_ATTR, ActivityQueueTarget

from ._fakes import (
    T0_UTC,
    FakeHesProfileReader,
    FakeProfileRuntimeContext,
    InMemoryProfileReadRepo,
    StubAssetRepo,
    StubBindingRepo,
)


def _seed_batch(repo: InMemoryProfileReadRepo) -> tuple[ProfileReadBatch, tuple[str, ...]]:
    batch = ProfileReadBatch(
        id="ig_prb_act",
        source_system="ORACLE_MDMS",
        request_id="REQ-ACT",
        request_fingerprint_sha256="b" * 64,
        key_reference=None,
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        profile_obis="1.0.94.91.0.255",
        command_to=ProfileCommandDestination.METER,
        priority=ProfileReadPriority.HIGH,
        start_date_utc=None,
        end_date_utc=None,
        expiry_at_utc=T0_UTC + timedelta(hours=1),
        retry_count_limit=1,
        retry_interval_seconds=300,
        total_devices=2,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.RECEIVED,
        temporal_workflow_id="profile-read:ig_prb_act",
        raw_event_id=None,
        ack_timestamp_utc=T0_UTC,
        created_at_utc=T0_UTC,
    )
    cmds = (
        ProfileReadCommand(
            id="ig_prc_bound",
            batch_id=batch.id,
            device_id="MTR-BOUND",
            tracking_id="TRK-1",
            status=ProfileReadCommandStatus.PENDING,
            attempts_used=0,
            next_attempt_at_utc=T0_UTC,
            dispatch_lease_expires_at_utc=None,
            hes_vendor=None,
            hes_connection_id=None,
            bronze_uri=None,
            delivery_ledger_id=None,
            status_delivery_ledger_id=None,
            records_published=0,
            error_code=None,
            error_message=None,
            execution_started_at_utc=None,
            completed_at_utc=None,
            updated_at_utc=T0_UTC,
        ),
        ProfileReadCommand(
            id="ig_prc_unbound",
            batch_id=batch.id,
            device_id="MTR-UNBOUND",
            tracking_id="TRK-2",
            status=ProfileReadCommandStatus.PENDING,
            attempts_used=0,
            next_attempt_at_utc=T0_UTC,
            dispatch_lease_expires_at_utc=None,
            hes_vendor=None,
            hes_connection_id=None,
            bronze_uri=None,
            delivery_ledger_id=None,
            status_delivery_ledger_id=None,
            records_published=0,
            error_code=None,
            error_message=None,
            execution_started_at_utc=None,
            completed_at_utc=None,
            updated_at_utc=T0_UTC,
        ),
    )
    repo.batches[batch.id] = batch
    for c in cmds:
        repo.commands[c.id] = c
    return batch, tuple(c.id for c in cmds)


@pytest.mark.unit
def test_profile_read_slice_declares_workflow_entity_policy_rules() -> None:
    assert PROFILE_READ_SLICE.name == "profile_read"
    assert len(PROFILE_READ_SLICE.workflows) == 25
    assert len(PROFILE_READ_SLICE.workflow_classes) == 17
    assert [t.trigger_name for t in PROFILE_READ_SLICE.stream_triggers] == [
        PROFILE_READ_CALLBACK_TRIGGER_NAME
    ]
    expected_types = (
        set(PROFILE_READ_WORKFLOW_BY_USE_CASE.values())
        | set(PROFILE_READ_RESPONSE_WORKFLOW_BY_USE_CASE.values())
        | set(PROFILE_READ_KAFKA_WORKFLOW_BY_USE_CASE.values())
        | {WORKFLOW_PROFILE_READ_EXPIRY_SWEEP}
    )
    assert {w.workflow_type for w in PROFILE_READ_SLICE.workflows} == expected_types
    operational = [w for w in PROFILE_READ_SLICE.workflows if not w.is_system]
    system = [w for w in PROFILE_READ_SLICE.workflows if w.is_system]
    assert len(operational) == 24
    assert [w.workflow_type for w in system] == [WORKFLOW_PROFILE_READ_EXPIRY_SWEEP]
    for wf in operational:
        assert wf.contains_pii is False
        assert wf.entity_keys == ("profile_read_batches", "profile_read_commands")
        filter_pairs = {(f.entity_key, f.param) for f in wf.entity_filters}
        assert filter_pairs == {
            ("profile_read_batches", "profile_name"),
            ("profile_read_batches", "command_to"),
            ("profile_read_commands", "profile_name"),
            ("profile_read_commands", "command_to"),
        }
    grouped = [w for w in operational if w.flow_group_key is not None]
    assert len(grouped) == 24
    assert tuple(spec.canonical_entity_type for spec in PROFILE_READ_SLICE.entity_table_specs) == (
        EnergyEntity.PROFILE_READ_BATCH.value,
        EnergyEntity.PROFILE_READ_COMMAND.value,
    )
    assert PROFILE_READ_SLICE.delivery_workflow_id_rules[0].entity_types == frozenset(
        {EnergyEntity.PROFILE_READ_COMMAND.value}
    )


@pytest.mark.unit
def test_egress_queue_routing_maps_unbound_to_default_vendor_to_egress() -> None:
    assert _egress_queue_for_vendor(UNBOUND_VENDOR_BUCKET) == WorkflowTaskQueue.DEFAULT.value
    assert _egress_queue_for_vendor("") == WorkflowTaskQueue.DEFAULT.value
    assert _egress_queue_for_vendor("zonos") == "egress.zonos"


@pytest.mark.unit
def test_execute_profile_chunk_activity_registers_on_default_plus_egress_tiers() -> None:
    tiers = getattr(ProfileReadActivities.execute_profile_chunk, ACTIVITY_TIERS_ATTR)
    assert ActivityQueueTarget.DEFAULT in tiers
    assert ActivityQueueTarget.EGRESS in tiers
    assert ACTIVITY_EXECUTE_PROFILE_CHUNK == "energy.profile_read.execute_profile_chunk"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_activities_group_due_chunk_by_vendor_skip_already_terminal_on_retry() -> None:
    repo = InMemoryProfileReadRepo()
    batch, _ = _seed_batch(repo)
    binding = MeterHesBinding.create(
        meter_serial="MTR-BOUND",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-primary",
        hes_device_id="ZD-1",
        protocol=ConnectionProtocol.REST,
    ).unwrap()
    ctx = FakeProfileRuntimeContext()
    reader = FakeHesProfileReader(
        outcome=Result.ok(HesProfileReadResult(raw_bytes=b"[]", captures=()))
    )
    activities = ProfileReadActivities(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        meter_asset_repo=cast(MeterAssetRepositoryPort, StubAssetRepo()),
        meter_hes_binding_repo=cast(
            MeterHesBindingRepositoryPort, StubBindingRepo({"MTR-BOUND": binding})
        ),
        obis_catalog_repo=None,
        readers={"zonos": reader},
    )

    due = await activities.load_due_chunk(
        LoadDueProfileChunkInput(batch_id=batch.id, now_iso_utc=T0_UTC.isoformat())
    )
    grouped = {g.vendor: g.command_ids for g in due.vendor_groups}
    assert grouped == {
        UNBOUND_VENDOR_BUCKET: ("ig_prc_unbound",),
        "zonos": ("ig_prc_bound",),
    }

    exec_res = await activities.execute_profile_chunk(
        ExecuteProfileChunkInput(
            batch_id=batch.id,
            vendor="zonos",
            command_ids=("ig_prc_bound",),
        )
    )
    assert exec_res.processed_count == 1
    assert exec_res.terminal_count == 1

    # Re-running the same chunk skips already-terminal command without re-calling HES
    retry_res = await activities.execute_profile_chunk(
        ExecuteProfileChunkInput(
            batch_id=batch.id,
            vendor="zonos",
            command_ids=("ig_prc_bound",),
        )
    )
    assert retry_res.processed_count == 0
    assert len(reader.calls) == 1

    # Execute unbound device (fails fast with DEVICE_NOT_FOUND) then finalize batch
    unbound_res = await activities.execute_profile_chunk(
        ExecuteProfileChunkInput(
            batch_id=batch.id,
            vendor=UNBOUND_VENDOR_BUCKET,
            command_ids=("ig_prc_unbound",),
        )
    )
    assert unbound_res.terminal_count == 1

    final = await activities.finalize_batch(FinalizeProfileBatchInput(batch_id=batch.id))
    assert final.status == ProfileReadBatchStatus.PARTIAL.value
    assert final.no_data_count == 1
    assert final.failed_count == 1
    assert repo.batches[batch.id].completed_at_utc == T0_UTC
