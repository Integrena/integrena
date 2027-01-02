"""Temporal time-skipping and DataConverter webhook contract tests for Phase 3 async workflows."""

from __future__ import annotations

import pytest
from temporalio import activity
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from correlation import (
    ACTIVITY_SWEEP_EXPIRED_CORRELATIONS,
    CORRELATION_EXPIRY_PASSTHROUGH_MODULES,
    WORKFLOW_CORRELATION_EXPIRY_SWEEP,
    CorrelationExpirySweepInput,
    CorrelationExpirySweepOutcome,
    CorrelationExpirySweepWorkflow,
)
from energy.use_cases.profile_read.instantaneous.meter_workflow import (
    InstantaneousMeterProfileResponseWorkflow,
)
from energy.use_cases.profile_read.workflow import (
    ACTIVITY_PROCESS_PROFILE_READ_RESPONSE,
    WORKFLOW_INSTANTANEOUS_METER_RESPONSE,
    ProcessProfileReadResponseInput,
    ProcessProfileReadResponseOutcomeDto,
    ProfileReadInboundOutcome,
    ProfileReadResponseWorkflowInput,
)
from energy.use_cases.remote_disconnection.workflow import (
    RemoteDisconnectInput,
    RemoteDisconnectResponseWorkflowInput,
)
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

    cb_in = converter.from_payloads(wire, [ProfileReadResponseWorkflowInput])[0]
    assert isinstance(cb_in, ProfileReadResponseWorkflowInput)
    assert cb_in.raw_event_id == "ig_raw_01JTEST"
    assert cb_in.connection_id == "ig_con_zonos_1"
    assert cb_in.policy_key == "custom_policy"

    disc_in = converter.from_payloads(wire, [RemoteDisconnectInput])[0]
    assert isinstance(disc_in, RemoteDisconnectInput)
    assert disc_in.raw_event_id == "ig_raw_01JTEST"
    assert disc_in.connection_id == "ig_con_zonos_1"

    resp_in = converter.from_payloads(wire, [RemoteDisconnectResponseWorkflowInput])[0]
    assert isinstance(resp_in, RemoteDisconnectResponseWorkflowInput)
    assert resp_in.raw_event_id == "ig_raw_01JTEST"
    assert resp_in.connection_id == "ig_con_zonos_1"
    assert disc_in.policy_key == "custom_policy"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_response_workflow_executes_callback_activity_in_temporal_sandbox() -> None:
    seen: list[ProcessProfileReadResponseInput] = []

    @activity.defn(name=ACTIVITY_PROCESS_PROFILE_READ_RESPONSE)
    async def _stub_callback(
        payload: ProcessProfileReadResponseInput,
    ) -> ProcessProfileReadResponseOutcomeDto:
        seen.append(payload)
        return ProcessProfileReadResponseOutcomeDto(
            outcome=ProfileReadInboundOutcome.SUCCESS.value,
            parent_workflow_id="profile-read:ig_prb_1",
            command_id="ig_prc_1",
            batch_id="ig_prb_1",
            records_published=3,
        )

    runner = build_sandbox_runner(
        passthrough_modules=(
            "command_dispatch.chunk_planner",
            "energy.domain.models.profile_read_enums",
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
            ProfileReadResponseWorkflowInput(
                raw_event_id="ig_raw_cb1",
                trace_id="ig_trc_cb1",
                connection_id="ig_con_hes1",
            ),
            id="cmd:zonos-cb:sandbox-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            result_type=ProcessProfileReadResponseOutcomeDto,
        )
    assert outcome.outcome == ProfileReadInboundOutcome.SUCCESS.value
    assert outcome.records_published == 3
    assert len(seen) == 1
    assert seen[0].child_workflow_id == "cmd:zonos-cb:sandbox-1"
    assert seen[0].child_workflow_type == WORKFLOW_INSTANTANEOUS_METER_RESPONSE


@pytest.mark.unit
@pytest.mark.asyncio
async def test_expiry_sweep_workflow_executes_activity_in_temporal_sandbox() -> None:
    @activity.defn(name=ACTIVITY_SWEEP_EXPIRED_CORRELATIONS)
    async def _stub_sweep(
        payload: CorrelationExpirySweepInput,
    ) -> CorrelationExpirySweepOutcome:
        return CorrelationExpirySweepOutcome(
            claimed_count=payload.limit,
            handled_count=2,
        )

    runner = build_sandbox_runner(passthrough_modules=CORRELATION_EXPIRY_PASSTHROUGH_MODULES)
    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            workflows=[CorrelationExpirySweepWorkflow],
            activities=[_stub_sweep],
            workflow_runner=runner,
        ),
    ):
        outcome = await env.client.execute_workflow(
            WORKFLOW_CORRELATION_EXPIRY_SWEEP,
            CorrelationExpirySweepInput(module_name="energy", limit=50),
            id="sys:correlation-expiry-sweep:test-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            result_type=CorrelationExpirySweepOutcome,
        )
    assert outcome.claimed_count == 50
    assert outcome.handled_count == 2
