"""Temporal time-skipping and DataConverter webhook contract tests for Phase 3 async workflows."""

from __future__ import annotations

import pytest
from temporalio import activity
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from energy.use_cases.profile_read.contracts import (
    ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,
    ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS,
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
    ProcessProfileReadCallbackInput,
    ProcessProfileReadCallbackOutcomeDto,
    ProfileReadCallbackOutcome,
    ProfileReadCallbackWorkflowInput,
    ProfileReadExpirySweepInput,
    ProfileReadExpirySweepOutcomeDto,
)
from energy.use_cases.profile_read.response_workflow import (
    InstantaneousMeterProfileResponseWorkflow,
    ProfileReadExpirySweepWorkflow,
)
from energy.use_cases.remote_disconnection.contracts import RemoteDisconnectBatchInput
from temporal.contracts import WorkflowTaskQueue
from temporal.runtime import build_sandbox_runner


@pytest.mark.unit
def test_webhook_command_workflow_inputs_deserialize_full_dispatch_payload() -> None:
    """Guarantee _dispatch_command.py claim_check_payload deserializes into all command inputs."""
    converter = DataConverter.default.payload_converter
    full_dispatch_payload = {
        "raw_event_id": "ig_raw_01JTEST",
        "trace_id": "ig_trc_01JTEST",
        "correlation_id": "ext-corr-99",
        "endpoint_slug": "zonos-profile-callbacks",
        "event_name": "profile.read.completed",
        "bronze_uri": "s3://bronze/webhooks/2026/12/30/raw.json",
        "connection_id": "ig_con_zonos_1",
        "policy_key": "custom_policy",
    }
    wire = converter.to_payloads([full_dispatch_payload])

    cb_in = converter.from_payloads(wire, [ProfileReadCallbackWorkflowInput])[0]
    assert isinstance(cb_in, ProfileReadCallbackWorkflowInput)
    assert cb_in.raw_event_id == "ig_raw_01JTEST"
    assert cb_in.connection_id == "ig_con_zonos_1"
    assert cb_in.policy_key == "custom_policy"

    disc_in = converter.from_payloads(wire, [RemoteDisconnectBatchInput])[0]
    assert isinstance(disc_in, RemoteDisconnectBatchInput)
    assert disc_in.raw_event_id == "ig_raw_01JTEST"
    assert disc_in.connection_id == "ig_con_zonos_1"
    assert disc_in.policy_key == "custom_policy"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_response_workflow_executes_callback_activity_in_temporal_sandbox() -> None:
    seen: list[ProcessProfileReadCallbackInput] = []

    @activity.defn(name=ACTIVITY_PROCESS_PROFILE_READ_CALLBACK)
    async def _stub_callback(
        payload: ProcessProfileReadCallbackInput,
    ) -> ProcessProfileReadCallbackOutcomeDto:
        seen.append(payload)
        return ProcessProfileReadCallbackOutcomeDto(
            outcome=ProfileReadCallbackOutcome.SUCCESS.value,
            parent_workflow_id="profile-read:ig_prb_1",
            command_id="ig_prc_1",
            batch_id="ig_prb_1",
            records_published=3,
        )

    runner = build_sandbox_runner(
        passthrough_modules=(
            "energy.domain.models.profile_read_enums",
            "energy.use_cases.profile_read.contracts",
        )
    )
    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            workflows=[InstantaneousMeterProfileResponseWorkflow],
            activities=[_stub_callback],
            workflow_runner=runner,
        ),
    ):
        outcome = await env.client.execute_workflow(
            WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
            ProfileReadCallbackWorkflowInput(
                raw_event_id="ig_raw_cb1",
                trace_id="ig_trc_cb1",
                connection_id="ig_con_hes1",
            ),
            id="cmd:zonos-cb:sandbox-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            result_type=ProcessProfileReadCallbackOutcomeDto,
        )
    assert outcome.outcome == ProfileReadCallbackOutcome.SUCCESS.value
    assert outcome.records_published == 3
    assert len(seen) == 1
    assert seen[0].child_workflow_id == "cmd:zonos-cb:sandbox-1"
    assert seen[0].child_workflow_type == WORKFLOW_INSTANTANEOUS_METER_RESPONSE


@pytest.mark.unit
@pytest.mark.asyncio
async def test_expiry_sweep_workflow_executes_activity_in_temporal_sandbox() -> None:
    @activity.defn(name=ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS)
    async def _stub_sweep(
        payload: ProfileReadExpirySweepInput,
    ) -> ProfileReadExpirySweepOutcomeDto:
        return ProfileReadExpirySweepOutcomeDto(
            claimed_count=payload.limit,
            expired_published_count=2,
        )

    runner = build_sandbox_runner(
        passthrough_modules=(
            "energy.domain.models.profile_read_enums",
            "energy.use_cases.profile_read.contracts",
        )
    )
    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            workflows=[ProfileReadExpirySweepWorkflow],
            activities=[_stub_sweep],
            workflow_runner=runner,
        ),
    ):
        outcome = await env.client.execute_workflow(
            WORKFLOW_PROFILE_READ_EXPIRY_SWEEP,
            ProfileReadExpirySweepInput(limit=50),
            id="sys:profile-read-expiry-sweep:test-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            result_type=ProfileReadExpirySweepOutcomeDto,
        )
    assert outcome.claimed_count == 50
    assert outcome.expired_published_count == 2
