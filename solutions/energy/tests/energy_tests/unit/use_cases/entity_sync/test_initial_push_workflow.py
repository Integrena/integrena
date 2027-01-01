"""Temporal DataConverter contract, time-skipping execution, and Replayer tests for Initial Push."""

from __future__ import annotations

import pytest
from temporalio import activity
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from energy.use_cases.entity_sync.contracts import (
    WORKFLOW_CONSUMER_INITIAL_PUSH,
    InitialPushPageResult,
    InitialPushWorkflowInput,
    InitialPushWorkflowResult,
)
from energy.use_cases.entity_sync.initial_push_workflow import (
    _ACTIVITY_PUSH_PAGE,
    ConsumerInitialPushWorkflow,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.runtime import build_sandbox_runner


@pytest.mark.unit
def test_initial_push_route_payload_deserializes_via_temporal_data_converter() -> None:
    """Guarantee sync_route_routes.py dict payload deserializes into InitialPushWorkflowInput."""
    converter = DataConverter.default.payload_converter
    route_dispatch_payload = {
        "route_id": "ig_esr_sap_to_portal",
        "target_connection_id": "ig_con_portal",
        "target_app_slug": "consumer_portal",
        "target_external_entity": "User",
        "origin_trace_id": "ig_trc_initial_push_01",
        "batch_size": 250,
    }
    wire = converter.to_payloads([route_dispatch_payload])
    decoded = converter.from_payloads(wire, [InitialPushWorkflowInput])[0]

    assert isinstance(decoded, InitialPushWorkflowInput)
    assert decoded.route_id == "ig_esr_sap_to_portal"
    assert decoded.target_connection_id == "ig_con_portal"
    assert decoded.target_app_slug == "consumer_portal"
    assert decoded.target_external_entity == "User"
    assert decoded.origin_trace_id == "ig_trc_initial_push_01"
    assert decoded.batch_size == 250
    assert decoded.after_consumer_id is None
    assert decoded.total_dispatched_so_far == 0
    assert decoded.total_failed_so_far == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_consumer_initial_push_workflow_paginates_replays_deterministically() -> None:
    """Execute ConsumerInitialPushWorkflow across 2 cursor pages and verify Temporal Replayer."""
    seen_cursors: list[str | None] = []

    @activity.defn(name=_ACTIVITY_PUSH_PAGE)
    async def _stub_push_page(req: InitialPushWorkflowInput) -> InitialPushPageResult:
        seen_cursors.append(req.after_consumer_id)
        if req.after_consumer_id is None:
            return InitialPushPageResult(
                dispatched_count=200,
                failed_count=2,
                next_cursor_id="ig_cns_page1_last",
                has_more=True,
            )
        return InitialPushPageResult(
            dispatched_count=45,
            failed_count=1,
            next_cursor_id=None,
            has_more=False,
        )

    runner = build_sandbox_runner(passthrough_modules=("energy.use_cases.entity_sync.contracts",))
    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            workflows=[ConsumerInitialPushWorkflow],
            activities=[_stub_push_page],
            workflow_runner=runner,
        ),
    ):
        handle = await env.client.start_workflow(
            WORKFLOW_CONSUMER_INITIAL_PUSH,
            InitialPushWorkflowInput(
                route_id="ig_esr_sap_to_portal",
                target_connection_id="ig_con_portal",
                target_app_slug="consumer_portal",
                target_external_entity="User",
                origin_trace_id="ig_trc_replay_gate",
                batch_size=200,
            ),
            id="entity-sync:initial-push:sandbox-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            result_type=InitialPushWorkflowResult,
        )
        outcome = await handle.result()
        history = await handle.fetch_history()

    assert seen_cursors == [None, "ig_cns_page1_last"]
    assert outcome.total_dispatched == 245
    assert outcome.total_failed == 3

    replayer = Replayer(
        workflows=[ConsumerInitialPushWorkflow],
        workflow_runner=runner,
    )
    await replayer.replay_workflow(history)
