"""Unit tests for late callback suppression, IDOR rejection, and crash-safe expiry sweeps."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import cast

import pytest

from correlation import (
    CorrelationExpiryActivities,
    CorrelationExpirySweepInput,
    WorkflowLink,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    MeterAssetRepositoryPort,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadName,
    ProfileReadPriority,
)
from energy.mappers.zonos.profile_mapper import ZONOS_VENDOR_KEY, ZonosProfilePayloadMapper
from energy.use_cases.profile_read.activities import ProfileReadActivities
from energy.use_cases.profile_read.response import handle_expired_profile_links
from energy.use_cases.profile_read.workflow import (
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    ProcessProfileReadResponseInput,
    ProfileReadInboundOutcome,
    ProfileReadResponseWorkflowInput,
)

from ._fakes import (
    T0_UTC,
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


def _seed_expired_awaiting_command(
    repo: InMemoryProfileReadRepo,
    *,
    hes_job_id: str,
    expiry: datetime,
) -> tuple[ProfileReadBatch, ProfileReadCommand]:
    batch = ProfileReadBatch(
        id=f"ig_prb_{hes_job_id}",
        source_system="ORACLE_MDMS",
        request_id=f"REQ-{hes_job_id}",
        request_fingerprint_sha256="e" * 64,
        key_reference="REF-EXP",
        profile_name=ProfileReadName.INSTANTANEOUS_PROFILE,
        profile_obis="1.0.94.91.0.255",
        command_to=ProfileCommandDestination.METER,
        priority=ProfileReadPriority.NORMAL,
        start_date_utc=None,
        end_date_utc=None,
        expiry_at_utc=expiry,
        retry_count_limit=1,
        retry_interval_seconds=60,
        total_devices=1,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.AWAITING_HES_DATA,
        temporal_workflow_id=f"profile-read:ig_prb_{hes_job_id}",
        raw_event_id="ig_raw_req_exp",
        ack_timestamp_utc=T0_UTC - timedelta(minutes=5),
        created_at_utc=T0_UTC - timedelta(minutes=5),
    )
    cmd = ProfileReadCommand(
        id=f"ig_prc_{hes_job_id}",
        batch_id=batch.id,
        device_id="MTR-EXP-1",
        tracking_id=f"TRK-{hes_job_id}",
        status=ProfileReadCommandStatus.AWAITING_HES_DATA,
        attempts_used=1,
        next_attempt_at_utc=None,
        dispatch_lease_expires_at_utc=None,
        hes_vendor="zonos",
        hes_connection_id="ig_con_hes1",
        hes_job_id=hes_job_id,
        bronze_uri=None,
        delivery_ledger_id=None,
        status_delivery_ledger_id=None,
        records_published=0,
        error_code=None,
        error_message=None,
        execution_started_at_utc=T0_UTC - timedelta(minutes=5),
        completed_at_utc=None,
        updated_at_utc=T0_UTC - timedelta(minutes=5),
    )
    repo.batches[batch.id] = batch
    repo.commands[cmd.id] = cmd
    return batch, cmd


@pytest.mark.unit
@pytest.mark.asyncio
async def test_async_callback_suppresses_late_idor_malformed_sweeps_expired() -> None:
    repo = InMemoryProfileReadRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    past_expiry = T0_UTC - timedelta(seconds=5)
    batch, cmd = _seed_expired_awaiting_command(repo, hes_job_id="hes-job-exp", expiry=past_expiry)
    _ = (
        await link_repo.register_links(
            (
                WorkflowLink.create(
                    module_name="energy",
                    root_workflow_id=batch.temporal_workflow_id,
                    parent_workflow_id=batch.temporal_workflow_id,
                    parent_workflow_type="energy.InstantaneousMeterProfileReadWorkflow",
                    child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
                    link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
                    status=WorkflowLinkStatus.WAITING,
                    correlation_key="zonos:hes-job-exp",
                    connection_id="ig_con_hes1",
                    vendor="zonos",
                    expires_at_utc=past_expiry,
                    clock=lambda: T0_UTC - timedelta(minutes=5),
                ),
            )
        )
    ).unwrap()
    raw_repo = FakeRawEventRepo(
        {
            "ig_raw_late": FakeRawEvent(
                id="ig_raw_late",
                source_system="zonos",
                bronze_uri=None,
                request_payload_json={
                    "hesJobId": "hes-job-exp",
                    "vendor": "zonos",
                    "envelopes": [],
                },
            ),
            "ig_raw_bad": FakeRawEvent(
                id="ig_raw_bad",
                source_system="zonos",
                bronze_uri="s3://bronze/bad.json",
                request_payload_json=None,
            ),
        }
    )
    ctx = FakeProfileRuntimeContext(
        workflow_link_repo=link_repo,
        raw_event_repo=raw_repo,
        object_storage=FakeObjectStorage({"s3://bronze/bad.json": b"{not-json"}),
    )
    acts = ProfileReadActivities(
        ctx=ctx.as_runtime_context(),
        profile_repo=repo,
        meter_asset_repo=cast(MeterAssetRepositoryPort, StubAssetRepo()),
        obis_catalog_repo=None,
        payload_mappers=MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfilePayloadMapper()}),
    )

    bad = await acts.process_inbound_response(
        ProcessProfileReadResponseInput(
            child_workflow_id="cmd:zonos-cb:bad",
            child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            request=ProfileReadResponseWorkflowInput(raw_event_id="ig_raw_bad", trace_id="t1"),
        )
    )
    assert bad.outcome == ProfileReadInboundOutcome.INVALID_PAYLOAD.value

    idor = await acts.process_inbound_response(
        ProcessProfileReadResponseInput(
            child_workflow_id="cmd:zonos-cb:idor",
            child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            request=ProfileReadResponseWorkflowInput(
                raw_event_id="ig_raw_late", trace_id="t2", connection_id="ig_con_other"
            ),
        )
    )
    assert idor.outcome == ProfileReadInboundOutcome.NOT_FOUND.value

    late = await acts.process_inbound_response(
        ProcessProfileReadResponseInput(
            child_workflow_id="cmd:zonos-cb:late",
            child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            request=ProfileReadResponseWorkflowInput(
                raw_event_id="ig_raw_late", trace_id="t3", connection_id="ig_con_hes1"
            ),
        )
    )
    assert late.outcome == ProfileReadInboundOutcome.LATE_SUPPRESSED.value
    assert len(ctx.kafka_publishes) == 0
    assert any(lnk.status is WorkflowLinkStatus.LATE_SUPPRESSED for lnk in link_repo.links)

    async def _expire_hook(links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        return await handle_expired_profile_links(
            ctx=ctx.as_runtime_context(),
            profile_repo=repo,
            meter_asset_repo=cast(MeterAssetRepositoryPort, StubAssetRepo()),
            expired_links=links,
            now_utc=now_utc,
            limit=50,
        )

    expiry_acts = CorrelationExpiryActivities(
        workflow_link_repo=link_repo,
        handlers={ENERGY_MODULE_NAME: _expire_hook},
        clock=ctx.clock,
    )
    sweep = await expiry_acts.sweep_expired_links(
        CorrelationExpirySweepInput(module_name=ENERGY_MODULE_NAME, limit=50)
    )
    assert sweep.claimed_count == 1
    assert sweep.handled_count == 1
    assert repo.commands[cmd.id].status is ProfileReadCommandStatus.EXPIRED
    assert repo.commands[cmd.id].error_code == ProfileReadErrorCode.COMMAND_EXPIRED.value
    assert repo.batches[batch.id].status is ProfileReadBatchStatus.EXPIRED


@pytest.mark.unit
@pytest.mark.asyncio
async def test_expiry_sweep_recovers_overdue_awaiting_command_when_link_already_expired() -> None:
    repo = InMemoryProfileReadRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    past_expiry = T0_UTC - timedelta(seconds=10)
    batch, cmd = _seed_expired_awaiting_command(
        repo, hes_job_id="hes-job-orphaned", expiry=past_expiry
    )
    ctx = FakeProfileRuntimeContext(workflow_link_repo=link_repo)

    async def _expire_hook(links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        return await handle_expired_profile_links(
            ctx=ctx.as_runtime_context(),
            profile_repo=repo,
            meter_asset_repo=cast(MeterAssetRepositoryPort, StubAssetRepo()),
            expired_links=links,
            now_utc=now_utc,
            limit=50,
        )

    expiry_acts = CorrelationExpiryActivities(
        workflow_link_repo=link_repo,
        handlers={ENERGY_MODULE_NAME: _expire_hook},
        clock=ctx.clock,
    )
    sweep = await expiry_acts.sweep_expired_links(
        CorrelationExpirySweepInput(module_name=ENERGY_MODULE_NAME, limit=50)
    )
    assert sweep.claimed_count == 0
    assert sweep.handled_count == 1
    assert repo.commands[cmd.id].status is ProfileReadCommandStatus.EXPIRED
    assert repo.batches[batch.id].status is ProfileReadBatchStatus.EXPIRED
