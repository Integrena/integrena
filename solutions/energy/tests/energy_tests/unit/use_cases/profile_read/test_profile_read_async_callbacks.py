"""Unit tests for Phase 3 async 202 Sync ACK dispatch, webhook callback binding, and expiry sweep."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import cast

import pytest

from correlation import WorkflowLink, WorkflowLinkKind, WorkflowLinkStatus
from energy.domain.models import (
    MeterAssetRepositoryPort,
    MeterHesBinding,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadName,
    ProfileReadPolicyConfig,
    ProfileReadPriority,
)
from energy.use_cases.profile_read._executor import execute_single_profile_command
from energy.use_cases.profile_read.contracts import (
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    ProcessProfileReadCallbackInput,
    ProfileReadCallbackOutcome,
    ProfileReadCallbackWorkflowInput,
)
from energy.use_cases.profile_read.ports import HesProfileReadOutcomeKind, HesProfileReadResult
from energy.use_cases.profile_read.response_activities import ProfileReadCallbackActivities
from energy.use_cases.profile_read.wiring import ZONOS_VENDOR_KEY, ZonosProfileCallbackMapper
from seedwork import ConnectionProtocol, Result

from ._fakes import (
    T0_UTC,
    FakeHesProfileReader,
    FakeProfileRuntimeContext,
    InMemoryProfileReadRepo,
    StubAssetRepo,
)
from ._fakes_async import (
    FakeObjectStorage,
    FakeRawEvent,
    FakeRawEventRepo,
    InMemoryWorkflowLinkRepo,
)


def _seed_meter_batch(
    repo: InMemoryProfileReadRepo,
    *,
    expiry: datetime | None = None,
) -> tuple[ProfileReadBatch, ProfileReadCommand]:
    batch = ProfileReadBatch(
        id="ig_prb_async1",
        source_system="ORACLE_MDMS",
        request_id="REQ-ASYNC-1",
        request_fingerprint_sha256="f" * 64,
        key_reference="REF-1",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        profile_obis="1.0.94.91.0.255",
        command_to=ProfileCommandDestination.METER,
        priority=ProfileReadPriority.NORMAL,
        start_date_utc=None,
        end_date_utc=None,
        expiry_at_utc=expiry or (T0_UTC + timedelta(minutes=15)),
        retry_count_limit=2,
        retry_interval_seconds=60,
        total_devices=1,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.PROCESSING,
        temporal_workflow_id="profile-read:ig_prb_async1",
        raw_event_id="ig_raw_req1",
        ack_timestamp_utc=T0_UTC,
        created_at_utc=T0_UTC,
        trace_id="ig_trc_root1",
    )
    cmd = ProfileReadCommand(
        id="ig_prc_async1",
        batch_id=batch.id,
        device_id="MTR-LIVE-1",
        tracking_id="TRK-LIVE-1",
        status=ProfileReadCommandStatus.DISPATCHING,
        attempts_used=0,
        next_attempt_at_utc=None,
        dispatch_lease_expires_at_utc=T0_UTC + timedelta(minutes=1),
        hes_vendor=None,
        hes_connection_id=None,
        bronze_uri=None,
        delivery_ledger_id=None,
        status_delivery_ledger_id=None,
        records_published=0,
        error_code=None,
        error_message=None,
        execution_started_at_utc=T0_UTC,
        completed_at_utc=None,
        updated_at_utc=T0_UTC,
    )
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    return batch, cmd


def _sample_zonos_callback_bytes(hes_job_id: str) -> bytes:
    payload = {
        "hesJobId": hes_job_id,
        "vendor": "zonos",
        "envelopes": [
            {
                "success": True,
                "value": [
                    {
                        "capturedAt": "2026-10-15T04:31:00Z",
                        "meteredValues": [
                            {"registerId": "1-0:1.8.0*255", "value": 1234.5, "unit": "kWh"}
                        ],
                    }
                ],
            }
        ],
    }
    return json.dumps(payload).encode("utf-8")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_async_202_dispatch_registers_waiting_link_then_callback_publishes_to_mdm() -> None:
    repo = InMemoryProfileReadRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    batch, cmd = _seed_meter_batch(repo)
    bronze_uri = "s3://bronze/webhooks/cb-1.json"
    ctx = FakeProfileRuntimeContext(
        workflow_link_repo=link_repo,
        raw_event_repo=FakeRawEventRepo(
            {
                "ig_raw_cb1": FakeRawEvent(
                    id="ig_raw_cb1",
                    source_system="zonos",
                    bronze_uri=bronze_uri,
                    request_payload_json=None,
                )
            }
        ),
        object_storage=FakeObjectStorage({bronze_uri: _sample_zonos_callback_bytes("hes-job-99")}),
    )
    reader = FakeHesProfileReader(
        outcome=Result.ok(
            HesProfileReadResult(
                raw_bytes=b'{"hesJobId":"hes-job-99"}',
                captures=(),
                outcome_kind=HesProfileReadOutcomeKind.ASYNC_ACCEPTED,
                hes_job_id="hes-job-99",
            )
        )
    )
    binding = MeterHesBinding.create(
        meter_serial="MTR-LIVE-1",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-primary",
        hes_device_id="Z-DEV-1",
        protocol=ConnectionProtocol.REST,
    ).unwrap()
    exec_res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        readers={"zonos": reader},
        batch=batch,
        command=cmd,
        binding=binding,
        asset=None,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset(),
    )
    assert exec_res.is_ok and exec_res.unwrap().is_awaiting_callback
    assert len(ctx.kafka_publishes) == 0
    assert repo.commands[cmd.id].status is ProfileReadCommandStatus.AWAITING_HES_DATA
    assert repo.commands[cmd.id].hes_job_id == "hes-job-99"
    assert len(link_repo.links) == 1
    initial_link = link_repo.links[0]
    assert initial_link.status is WorkflowLinkStatus.WAITING

    held = (await repo.finalize_batch(batch_id=batch.id, now_utc=T0_UTC)).unwrap()
    assert held.status is ProfileReadBatchStatus.AWAITING_HES_DATA

    acts = ProfileReadCallbackActivities(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        meter_asset_repo=cast(MeterAssetRepositoryPort, StubAssetRepo()),
        obis_catalog_repo=None,
        callback_mappers=MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfileCallbackMapper()}),
    )
    cb_out = await acts.process_async_callback(
        ProcessProfileReadCallbackInput(
            child_workflow_id="cmd:zonos-cb:abc123",
            child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            callback=ProfileReadCallbackWorkflowInput(
                raw_event_id="ig_raw_cb1",
                trace_id="ig_trc_cb1",
                connection_id="ig_con_hes1",
            ),
        )
    )
    assert cb_out.outcome == ProfileReadCallbackOutcome.SUCCESS.value
    assert cb_out.parent_workflow_id == batch.temporal_workflow_id
    assert cb_out.records_published == 1
    assert len(ctx.kafka_publishes) == 1
    assert ctx.kafka_publishes[0].correlation_id == "cmd:zonos-cb:abc123"
    assert link_repo.links[0].status == WorkflowLinkStatus.COMPLETED
    assert repo.batches[batch.id].status is ProfileReadBatchStatus.COMPLETED

    # Duplicate callback is idempotently ignored without re-publishing.
    dup = await acts.process_async_callback(
        ProcessProfileReadCallbackInput(
            child_workflow_id="cmd:zonos-cb:dup999",
            child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            callback=ProfileReadCallbackWorkflowInput(
                raw_event_id="ig_raw_cb1",
                trace_id="ig_trc_cb2",
                connection_id="ig_con_hes1",
            ),
        )
    )
    assert dup.outcome == ProfileReadCallbackOutcome.DUPLICATE_IGNORED.value
    assert len(ctx.kafka_publishes) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_async_callback_marks_link_failed_when_command_record_missing() -> None:
    repo = InMemoryProfileReadRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    _ = (
        await link_repo.register_links(
            (
                WorkflowLink.create(
                    module_name="energy",
                    root_workflow_id="profile-read:ig_prb_missing",
                    parent_workflow_id="profile-read:ig_prb_missing",
                    parent_workflow_type="energy.InstantaneousMeterProfileReadWorkflow",
                    child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
                    link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
                    status=WorkflowLinkStatus.WAITING,
                    correlation_key="zonos:hes-job-ghost",
                    connection_id="ig_con_hes1",
                    vendor="zonos",
                    expires_at_utc=T0_UTC + timedelta(minutes=10),
                    clock=lambda: T0_UTC,
                ),
            )
        )
    ).unwrap()
    ctx = FakeProfileRuntimeContext(
        workflow_link_repo=link_repo,
        raw_event_repo=FakeRawEventRepo(
            {
                "ig_raw_ghost": FakeRawEvent(
                    id="ig_raw_ghost",
                    source_system="zonos",
                    bronze_uri=None,
                    request_payload_json={
                        "hesJobId": "hes-job-ghost",
                        "vendor": "zonos",
                        "envelopes": [],
                    },
                )
            }
        ),
    )
    acts = ProfileReadCallbackActivities(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        meter_asset_repo=cast(MeterAssetRepositoryPort, StubAssetRepo()),
        obis_catalog_repo=None,
        callback_mappers=MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfileCallbackMapper()}),
    )
    res = await acts.process_async_callback(
        ProcessProfileReadCallbackInput(
            child_workflow_id="cmd:zonos-cb:ghost",
            child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            callback=ProfileReadCallbackWorkflowInput(
                raw_event_id="ig_raw_ghost", trace_id="t-ghost", connection_id="ig_con_hes1"
            ),
        )
    )
    assert res.outcome == ProfileReadCallbackOutcome.COMMAND_NOT_FOUND.value
    assert link_repo.links[0].status is WorkflowLinkStatus.FAILED
