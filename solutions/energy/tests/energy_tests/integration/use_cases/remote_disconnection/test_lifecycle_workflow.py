"""Temporal workflow integration tests for remote disconnect window deferral, cancel & expiry."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from calendars.domain import CalendarEventKind, OperationalCalendarEvent
from energy.domain.models import (
    DeviceCommandBatchStatus,
    DisconnectReasonCode,
    HappyHourBlackout,
    HesDispatchMode,
)
from energy.use_cases.remote_disconnection.workflow import (
    CancelDisconnectBatchSignal,
    PaymentClearedSignal,
    RemoteDisconnectInput,
    RemoteDisconnectWorkflow,
)
from temporal import WorkflowCatalog, WorkflowTaskQueue

from ....unit.use_cases.remote_disconnection._harness import (
    FakeHesCommandPort,
    build_disconnect_activities,
    make_asset,
    make_binding,
    open_policy,
    run_disconnect_workers,
)
from ....unit.use_cases.remote_disconnection._repos import (
    InMemoryCalendarRepo,
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryPolicyRepo,
    InMemoryRawEventRepo,
)
from ....unit.use_cases.workflows._fakes import InMemoryMeterAssetRepo


@pytest.mark.narrow_integration
async def test_happy_hour_deferral_skips_meter_on_payment_cleared_signal() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        # Advance out of late-night midnight boundary so a 35-minute local Happy Hour never wraps.
        if wf_now.hour == 23 or (wf_now.hour == 0 and wf_now.minute < 10):
            await env.sleep(timedelta(hours=2))
            wf_now = await env.get_current_time()
        hh_start = (wf_now - timedelta(minutes=5)).strftime("%H:%M")
        hh_end = (wf_now + timedelta(minutes=30)).strftime("%H:%M")
        policy = open_policy(
            happy_hours=(
                HappyHourBlackout.create(
                    start_local=hh_start,
                    end_local=hh_end,
                    label="Peak Happy Hour",
                ).unwrap(),
            ),
            require_payment_recheck=False,
        )
        raw_repo = InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_hh_1",
            {
                "batch_id": "MDM-HH-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "commands": [
                    {
                        "external_command_id": "H-1",
                        "meter_serial": "MH-1",
                        "account_number": "AH-1",
                    },
                    {
                        "external_command_id": "H-2",
                        "meter_serial": "MH-2",
                        "account_number": "AH-2",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        hes_port = FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
        activities = build_disconnect_activities(
            policy_repo=InMemoryPolicyRepo(policy),
            raw_event_repo=raw_repo,
            meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MH-1"), make_asset("MH-2")]),
            meter_hes_binding_repo=InMemoryHesBindingRepo(
                [make_binding("MH-1"), make_binding("MH-2")]
            ),
            hes_command_port=hes_port,
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectWorkflow,))
        async with run_disconnect_workers(env.client, catalog, activities):
            handle = await env.client.start_workflow(
                RemoteDisconnectWorkflow.run,
                RemoteDisconnectInput(
                    raw_event_id="ig_raw_hh_1",
                    correlation_id="cor-hh-1",
                ),
                id="disconnect-hh-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            for _ in range(50):
                progress = await handle.query(RemoteDisconnectWorkflow.get_progress)
                if progress.phase == "WAITING_WINDOW" and progress.next_window_open_utc is not None:
                    break
                await asyncio.sleep(0.05)
            else:
                pytest.fail("Workflow did not enter WAITING_WINDOW during Happy Hour blackout")
            await handle.signal(
                RemoteDisconnectWorkflow.on_payment_cleared,
                PaymentClearedSignal(account_number="AH-1", payment_reference="PAY-999"),
            )
            outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.skipped_count == 1
    assert outcome.succeeded_count == 1
    assert [r.partition_key for r in hes_port.dispatched] == ["MH-2"]


@pytest.mark.narrow_integration
async def test_operator_cancel_signal_during_window_wait_cancels_batch() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        if wf_now.hour == 23 or (wf_now.hour == 0 and wf_now.minute < 10):
            await env.sleep(timedelta(hours=2))
            wf_now = await env.get_current_time()
        hh_start = (wf_now - timedelta(minutes=5)).strftime("%H:%M")
        hh_end = (wf_now + timedelta(minutes=45)).strftime("%H:%M")
        policy = open_policy(
            happy_hours=(
                HappyHourBlackout.create(
                    start_local=hh_start,
                    end_local=hh_end,
                    label="Evening Blackout",
                ).unwrap(),
            ),
            require_payment_recheck=False,
        )
        raw_repo = InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_can_win_1",
            {
                "batch_id": "MDM-CAN-WIN-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "commands": [
                    {
                        "external_command_id": "XW-1",
                        "meter_serial": "MXW-1",
                        "account_number": "AXW-1",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        hes_port = FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED)
        activities = build_disconnect_activities(
            policy_repo=InMemoryPolicyRepo(policy),
            raw_event_repo=raw_repo,
            meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MXW-1")]),
            meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MXW-1")]),
            hes_command_port=hes_port,
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectWorkflow,))
        async with run_disconnect_workers(env.client, catalog, activities):
            handle = await env.client.start_workflow(
                RemoteDisconnectWorkflow.run,
                RemoteDisconnectInput(
                    raw_event_id="ig_raw_can_win_1",
                    correlation_id="cor-can-win-1",
                ),
                id="disconnect-can-win-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            for _ in range(50):
                progress = await handle.query(RemoteDisconnectWorkflow.get_progress)
                if progress.phase == "WAITING_WINDOW" and progress.next_window_open_utc is not None:
                    break
                await asyncio.sleep(0.05)
            else:
                pytest.fail("Workflow did not enter WAITING_WINDOW within poll window")
            await handle.signal(
                RemoteDisconnectWorkflow.on_cancel_batch,
                CancelDisconnectBatchSignal(reason="Storm warning issued"),
            )
            outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.CANCELLED.value
    assert outcome.cancelled_count == 1
    assert hes_port.dispatched == []


@pytest.mark.narrow_integration
async def test_expired_before_window_marks_batch_expired() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        holiday_today = OperationalCalendarEvent.create(
            event_date=wf_now.date(),
            kind=CalendarEventKind.PUBLIC_HOLIDAY,
            name="National Holiday",
        ).unwrap()
        holiday_tomorrow = OperationalCalendarEvent.create(
            event_date=wf_now.date() + timedelta(days=1),
            kind=CalendarEventKind.PUBLIC_HOLIDAY,
            name="National Holiday Day 2",
        ).unwrap()
        policy_repo = InMemoryPolicyRepo(open_policy(require_payment_recheck=False))
        calendar_repo = InMemoryCalendarRepo(events=(holiday_today, holiday_tomorrow))
        cmd_repo = InMemoryDeviceCommandRepo()
        raw_repo = InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_hol_1",
            {
                "batch_id": "MDM-HOL-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "expires_at_utc": (wf_now + timedelta(hours=2)).isoformat(),
                "commands": [
                    {
                        "external_command_id": "HL-1",
                        "meter_serial": "M-HL-1",
                        "account_number": "A-HL-1",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        activities = build_disconnect_activities(
            policy_repo=policy_repo,
            calendar_repo=calendar_repo,
            command_repo=cmd_repo,
            raw_event_repo=raw_repo,
            meter_asset_repo=InMemoryMeterAssetRepo([make_asset("M-HL-1")]),
            meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("M-HL-1")]),
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectWorkflow,))
        async with run_disconnect_workers(env.client, catalog, activities):
            outcome = await env.client.execute_workflow(
                RemoteDisconnectWorkflow.run,
                RemoteDisconnectInput(
                    raw_event_id="ig_raw_hol_1",
                    correlation_id="cor-hol-1",
                ),
                id="disconnect-hol-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

    assert outcome.status == DeviceCommandBatchStatus.EXPIRED.value
    assert outcome.expired_count == 1
    cmd = next(iter(cmd_repo.commands.values()))
    assert cmd.outcome_reason_code is DisconnectReasonCode.EXPIRED_BEFORE_WINDOW
