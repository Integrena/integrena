"""Temporal workflow integration tests for 2-step RemoteDisconnect dispatch & callback modes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from audit import RawEventStatus
from connections.domain import ConnectionProtocol
from correlation import WorkflowLinkStatus
from energy.domain.models import (
    DeviceCommandBatchStatus,
    HesDispatchMode,
)
from energy.domain.rules import MeterBillingStatusSnapshot
from energy.manifest import ENERGY_PASSTHROUGH_MODULES
from energy.use_cases.remote_disconnection.response_workflow import (
    RemoteDisconnectResponseWorkflow,
)
from energy.use_cases.remote_disconnection.workflow import (
    DisconnectWorkflowOutcomeStatus,
    RemoteDisconnectInboundOutcome,
    RemoteDisconnectInput,
    RemoteDisconnectResponseWorkflowInput,
    RemoteDisconnectWorkflow,
)
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    replay_workflow_history_json,
)

from ....unit.use_cases.profile_read._fakes_async import InMemoryWorkflowLinkRepo
from ....unit.use_cases.remote_disconnection._harness import (
    FakeCisBillingPort,
    FakeHesCommandPort,
    FakeMdmResultPort,
    build_disconnect_activities,
    make_asset,
    make_binding,
    open_policy,
    run_disconnect_workers,
)
from ....unit.use_cases.remote_disconnection._repos import (
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryPolicyRepo,
    InMemoryRawEventRepo,
)
from ....unit.use_cases.workflows._fakes import InMemoryMeterAssetRepo


@pytest.mark.narrow_integration
async def test_sync_rest_hes_completes_with_aggregated_callback() -> None:
    raw_repo = InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=5)
    raw_repo.seed_json(
        "ig_raw_sync_1",
        {
            "batch_id": "MDM-SYNC-1",
            "source_system": "oracle_mdm",
            "response_mode": "AGGREGATED_FINAL",
            "callback_transport": "WEBHOOK",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "C-1", "meter_serial": "M-1", "account_number": "A-1"},
                {"external_command_id": "C-2", "meter_serial": "M-2", "account_number": "A-2"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
    cis_port = FakeCisBillingPort(
        {
            "A-1": MeterBillingStatusSnapshot(account_number="A-1", is_paid_in_full=False),
            "A-2": MeterBillingStatusSnapshot(account_number="A-2", is_paid_in_full=False),
        }
    )
    mdm_cb = FakeMdmResultPort()
    activities = build_disconnect_activities(
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("M-1"), make_asset("M-2")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("M-1"), make_binding("M-2")]),
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_result_port=mdm_cb,
    )
    catalog = WorkflowCatalog.from_workflows(
        (RemoteDisconnectWorkflow, RemoteDisconnectResponseWorkflow)
    )

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectWorkflow.run,
            RemoteDisconnectInput(
                raw_event_id="ig_raw_sync_1",
                correlation_id="cor-sync-1",
            ),
            id="disconnect-sync-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        outcome = await handle.result()
        history_json = (await handle.fetch_history()).to_json()

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.succeeded_count == 2
    assert outcome.result_delivered is True
    assert len(mdm_cb.deliveries) == 1
    assert mdm_cb.deliveries[0][0] == "AGGREGATED_FINAL"
    assert raw_repo.events["ig_raw_sync_1"].status is RawEventStatus.NORMALIZED

    replay_res = await replay_workflow_history_json(
        workflows=(RemoteDisconnectWorkflow,),
        workflow_id="disconnect-sync-wf-1",
        history_json=history_json,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
    )
    assert replay_res.is_ok


@pytest.mark.narrow_integration
async def test_async_hes_two_step_workflows_stream_callbacks_to_mdm() -> None:
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=5)
    raw_repo.seed_json(
        "ig_raw_async_1",
        {
            "batch_id": "MDM-ASYNC-1",
            "source_system": "oracle_mdm",
            "response_mode": "STREAMING",
            "callback_transport": "KAFKA",
            "callback_target": "energy.mdm.callbacks",
            "commands": [
                {"external_command_id": "CA-1", "meter_serial": "MA-1", "account_number": "AA-1"},
                {"external_command_id": "CA-2", "meter_serial": "MA-2", "account_number": "AA-2"},
            ],
        },
        received_at=now_wall,
    )
    raw_repo.seed_json(
        "ig_raw_resp_1",
        {
            "source_system": "landis_gyr",
            "hes_vendor": "landis_gyr",
            "hes_command_id": "hes-async-MA-1",
            "status": "SUCCEEDED",
            "detail": "Opened",
        },
        received_at=now_wall + timedelta(seconds=10),
    )
    raw_repo.seed_json(
        "ig_raw_resp_2",
        {
            "source_system": "landis_gyr",
            "hes_vendor": "landis_gyr",
            "hes_command_id": "hes-async-MA-2",
            "status": "FAILED",
            "reason_code": "FAILED_RELAY_FAULT",
            "detail": "Contactor stuck",
        },
        received_at=now_wall + timedelta(seconds=20),
    )
    hes_port = FakeHesCommandPort(
        mode=HesDispatchMode.ASYNC_ACCEPTED,
        transport=ConnectionProtocol.KAFKA,
    )
    cis_port = FakeCisBillingPort(
        {
            "AA-1": MeterBillingStatusSnapshot(account_number="AA-1", is_paid_in_full=False),
            "AA-2": MeterBillingStatusSnapshot(account_number="AA-2", is_paid_in_full=False),
        }
    )
    mdm_cb = FakeMdmResultPort()
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MA-1"), make_asset("MA-2")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MA-1"), make_binding("MA-2")]),
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_result_port=mdm_cb,
        workflow_link_repo=link_repo,
    )
    catalog = WorkflowCatalog.from_workflows(
        (RemoteDisconnectWorkflow, RemoteDisconnectResponseWorkflow)
    )

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        # Step 1 (Send to HES) completes immediately without sleeping for HES callbacks.
        step1_outcome = await env.client.execute_workflow(
            RemoteDisconnectWorkflow.run,
            RemoteDisconnectInput(
                raw_event_id="ig_raw_async_1",
                correlation_id="cor-async-1",
                source_transport="KAFKA",
            ),
            id="disconnect-async-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        assert step1_outcome.status == DisconnectWorkflowOutcomeStatus.AWAITING_HES_RESPONSES.value
        assert step1_outcome.awaiting_hes_count == 2
        assert len(link_repo.links) == 2

        # Step 2 (Receive from HES) processes each callback independently.
        resp1_handle = await env.client.start_workflow(
            RemoteDisconnectResponseWorkflow.run,
            RemoteDisconnectResponseWorkflowInput(
                raw_event_id="ig_raw_resp_1",
                trace_id="trace-resp-1",
                endpoint_slug="hes-disconnect-responses",
            ),
            id="disconnect-resp-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        resp1 = await resp1_handle.result()
        resp1_history_json = (await resp1_handle.fetch_history()).to_json()

        resp2 = await env.client.execute_workflow(
            RemoteDisconnectResponseWorkflow.run,
            RemoteDisconnectResponseWorkflowInput(
                raw_event_id="ig_raw_resp_2",
                trace_id="trace-resp-2",
                endpoint_slug="hes-disconnect-responses",
            ),
            id="disconnect-resp-wf-2",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert resp1.outcome == RemoteDisconnectInboundOutcome.SUCCESS.value
    assert resp1.parent_workflow_id == "disconnect-async-wf-1"
    assert resp2.outcome == RemoteDisconnectInboundOutcome.SUCCESS.value
    assert resp2.parent_workflow_id == "disconnect-async-wf-1"

    saved_batch = await cmd_repo.get_batch_by_id(step1_outcome.batch_id)
    assert saved_batch is not None
    assert saved_batch.status is DeviceCommandBatchStatus.PARTIAL
    assert saved_batch.succeeded_count == 1
    assert saved_batch.failed_count == 1

    event_kinds = [ek for ek, _, _ in mdm_cb.deliveries]
    assert event_kinds.count("COMMAND_RESULT") == 2
    assert event_kinds[-1] == "BATCH_COMPLETED"

    replay_resp = await replay_workflow_history_json(
        workflows=(RemoteDisconnectResponseWorkflow,),
        workflow_id="disconnect-resp-wf-1",
        history_json=resp1_history_json,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
    )
    assert replay_resp.is_ok


@pytest.mark.narrow_integration
async def test_post_dispatch_worker_cancel_suppresses_late_hes_callback() -> None:
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=2)
    raw_repo.seed_json(
        "ig_raw_post_can_1",
        {
            "batch_id": "MDM-POSTCAN-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "PC-1", "meter_serial": "MPC-1", "account_number": "APC-1"}
            ],
        },
        received_at=now_wall,
    )
    raw_repo.seed_json(
        "ig_raw_post_can_late",
        {
            "source_system": "landis_gyr",
            "hes_vendor": "landis_gyr",
            "hes_command_id": "hes-async-MPC-1",
            "status": "SUCCEEDED",
        },
        received_at=now_wall + timedelta(minutes=5),
    )
    hes_port = FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED)
    mdm_cb = FakeMdmResultPort()
    activities = build_disconnect_activities(
        policy_repo=InMemoryPolicyRepo(open_policy(require_payment_recheck=False)),
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MPC-1")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MPC-1")]),
        hes_command_port=hes_port,
        mdm_result_port=mdm_cb,
        workflow_link_repo=link_repo,
    )
    catalog = WorkflowCatalog.from_workflows(
        (RemoteDisconnectWorkflow, RemoteDisconnectResponseWorkflow)
    )

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        dispatch_out = await env.client.execute_workflow(
            RemoteDisconnectWorkflow.run,
            RemoteDisconnectInput(raw_event_id="ig_raw_post_can_1", correlation_id="cor-pc-1"),
            id="disconnect-postcan-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        assert dispatch_out.status == DisconnectWorkflowOutcomeStatus.AWAITING_HES_RESPONSES.value

        # Operator cancels after Step 1 already completed -> API dispatches cmd-cancel:{batch_id}.
        cancel_out = await env.client.execute_workflow(
            RemoteDisconnectWorkflow.run,
            RemoteDisconnectInput(
                cancel_batch_id=dispatch_out.batch_id,
                cancel_requested=True,
                cancel_reason="Storm warning issued",
                correlation_id=f"cancel:{dispatch_out.batch_id}",
            ),
            id=f"cmd-cancel:{dispatch_out.batch_id}",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        assert cancel_out.status == DeviceCommandBatchStatus.CANCELLED.value
        assert cancel_out.cancelled_count == 1
        assert len(hes_port.cancelled) == 1
        assert link_repo.links[0].status is WorkflowLinkStatus.CANCELLED

        # Late HES callback arrives after cancellation -> suppressed via CANCELLED WorkflowLink.
        late_out = await env.client.execute_workflow(
            RemoteDisconnectResponseWorkflow.run,
            RemoteDisconnectResponseWorkflowInput(
                raw_event_id="ig_raw_post_can_late",
                trace_id="trace-late-pc-1",
                endpoint_slug="hes-disconnect-responses",
            ),
            id="disconnect-postcan-late-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        assert late_out.outcome == RemoteDisconnectInboundOutcome.LATE_SUPPRESSED.value
