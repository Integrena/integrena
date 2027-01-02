"""Unit tests verifying zero dual correlation across RemoteDisconnect Step 1 & Step 2."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from correlation import (
    CorrelationRepositoryPort,
    WorkflowCorrelation,
    WorkflowLinkStatus,
)
from energy.domain.models import DeviceCommandBatchStatus, DeviceCommandStatus, HesDispatchMode
from energy.use_cases.remote_disconnection.workflow import (
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    DispatchHesChunkRequestDto,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    InitializeBatchRequestDto,
    PlanDispatchRequestDto,
    ProcessDisconnectResponseInput,
    RemoteDisconnectInboundOutcome,
    RemoteDisconnectResponseWorkflowInput,
)
from http_api import PlatformCommandCorrelationResolver
from seedwork import DomainError, JsonDict, Result

from ..profile_read._fakes_async import InMemoryWorkflowLinkRepo
from ..workflows._fakes import InMemoryMeterAssetRepo
from ._harness import (
    FakeHesCommandPort,
    FakeMdmResultPort,
    build_disconnect_activities,
    make_asset,
    make_binding,
    open_policy,
)
from ._repos import (
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryPolicyRepo,
    InMemoryRawEventRepo,
)

_NOW = datetime(2026, 6, 1, 14, 0, 0, tzinfo=UTC)


class _InMemoryCorrelationRepo(CorrelationRepositoryPort):
    def __init__(self) -> None:
        self._by_key: dict[tuple[str, str], WorkflowCorrelation] = {}

    async def register(
        self, correlation: WorkflowCorrelation
    ) -> Result[WorkflowCorrelation, DomainError]:
        key = (correlation.module_name, correlation.correlation_key)
        existing = self._by_key.get(key)
        if existing is None:
            self._by_key[key] = correlation
            return Result.ok(correlation)
        merged = replace(
            existing,
            workflow_id=correlation.workflow_id,
            workflow_type=correlation.workflow_type,
            signal_name=correlation.signal_name,
            secondary_key=correlation.secondary_key or existing.secondary_key,
            group_key=correlation.group_key or existing.group_key,
            connection_id=correlation.connection_id or existing.connection_id,
            vendor=correlation.vendor or existing.vendor,
            is_terminal=correlation.is_terminal,
            expires_at_utc=correlation.expires_at_utc or existing.expires_at_utc,
            updated_at_utc=correlation.updated_at_utc,
        )
        self._by_key[key] = merged
        return Result.ok(merged)

    async def attach_secondary_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        secondary_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[WorkflowCorrelation | None, DomainError]:
        rec = self._by_key.get((module_name.lower(), correlation_key))
        if rec is None:
            return Result.ok(None)
        updated = rec.with_secondary_key(secondary_key, clock=lambda: updated_at_utc or _NOW)
        self._by_key[(module_name.lower(), correlation_key)] = updated
        return Result.ok(updated)

    async def mark_terminal(
        self,
        *,
        module_name: str,
        correlation_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        key = (module_name.lower(), correlation_key)
        rec = self._by_key.get(key)
        if rec is None:
            return Result.ok(False)
        self._by_key[key] = rec.mark_terminal(clock=lambda: updated_at_utc or _NOW)
        return Result.ok(True)

    async def get_by_id(self, correlation_id: str) -> WorkflowCorrelation | None:
        return next((r for r in self._by_key.values() if r.id == correlation_id), None)

    async def find_by_key(
        self,
        *,
        correlation_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        for rec in self._by_key.values():
            if rec.correlation_key != correlation_key:
                continue
            if module_name is not None and rec.module_name != module_name.lower():
                continue
            if rec.matches_scope(connection_id=connection_id, vendor=vendor):
                return rec
        return None

    async def find_by_secondary_key(
        self,
        *,
        secondary_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        for rec in self._by_key.values():
            if rec.secondary_key != secondary_key:
                continue
            if module_name is not None and rec.module_name != module_name.lower():
                continue
            if rec.matches_scope(connection_id=connection_id, vendor=vendor):
                return rec
        return None

    async def list_active_by_group_key(
        self,
        *,
        group_key: str,
        module_name: str | None = None,
        signal_name: str | None = None,
    ) -> tuple[WorkflowCorrelation, ...]:
        return tuple(
            rec
            for rec in self._by_key.values()
            if rec.group_key == group_key
            and not rec.is_terminal
            and (module_name is None or rec.module_name == module_name.lower())
            and (signal_name is None or rec.signal_name == signal_name)
        )

    async def record_late_signal(
        self,
        *,
        correlation_id: str,
        payload: JsonDict | None = None,
        received_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        for key, rec in self._by_key.items():
            if rec.id == correlation_id:
                self._by_key[key] = rec.record_late_signal(
                    payload, received_at_utc=received_at_utc or _NOW
                )
                return Result.ok(True)
        return Result.ok(False)

    async def prune_expired(
        self,
        *,
        cutoff_utc: datetime,
        batch_size: int = 1000,
    ) -> Result[int, DomainError]:
        _ = (cutoff_utc, batch_size)
        return Result.ok(0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_disconnect_correlation_lifecycle_uses_workflow_link_after_dispatch() -> None:
    corr_repo = _InMemoryCorrelationRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    mdm_cb = FakeMdmResultPort()
    raw_repo.seed_json(
        "ig_raw_life_1",
        {
            "batch_id": "EXT-LIFE-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [{"meter_serial": "MTR-LIFE-1", "account_number": "ACCT-9001"}],
        },
        received_at=_NOW,
    )

    activities = build_disconnect_activities(
        policy_repo=InMemoryPolicyRepo(open_policy(require_payment_recheck=False)),
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MTR-LIFE-1")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MTR-LIFE-1", "landis_gyr")]),
        hes_command_port=FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED),
        mdm_result_port=mdm_cb,
        correlation_repo=corr_repo,
        workflow_link_repo=link_repo,
        clock=lambda: _NOW + timedelta(seconds=30),
    )

    init_res = await activities.initialize_disconnect_batch(
        InitializeBatchRequestDto(
            workflow_id="wf-disc-life-1",
            raw_event_id="ig_raw_life_1",
            correlation_id="corr-life-1",
            endpoint_slug="mdm-commands",
            now_utc=_NOW.isoformat(),
        )
    )
    cmd_resolver = PlatformCommandCorrelationResolver(
        repository=corr_repo,
        module_name="energy",
        group_signal_names=("payment_cleared",),
    )
    pay_target = await cmd_resolver.resolve_signal_targets(
        endpoint_slug="cis-payments",
        bound_connection_id=None,
        bound_vendor=None,
        signal_name="payment_cleared",
        correlation_value="ACCT-9001",
    )
    assert pay_target.workflow_ids == ("wf-disc-life-1",)

    plan_res = await activities.evaluate_and_plan_disconnect_dispatch(
        PlanDispatchRequestDto(
            batch_id=init_res.batch_id,
            policy_key=init_res.policy_key,
            correlation_id="corr-life-1",
            now_utc=_NOW.isoformat(),
        )
    )
    assert plan_res.eligible_count == 1
    dispatch_res = await activities.dispatch_hes_command_chunk(
        DispatchHesChunkRequestDto(
            batch_id=init_res.batch_id,
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            correlation_id="corr-life-1",
            now_utc=_NOW.isoformat(),
        )
    )
    assert dispatch_res.async_dispatched_count == 1

    # Pre-dispatch payment_cleared correlation closed immediately on HES dispatch (zero dual correlation).
    post_pay_target = await cmd_resolver.resolve_signal_targets(
        endpoint_slug="cis-payments",
        bound_connection_id=None,
        bound_vendor=None,
        signal_name="payment_cleared",
        correlation_value="ACCT-9001",
    )
    assert post_pay_target.workflow_ids == ()

    # Async HES correlation lives exclusively on Root-1 WorkflowLink.
    assert len(link_repo.links) == 1
    initial_link = link_repo.links[0]
    assert initial_link.correlation_key == "landis_gyr:hes-async-MTR-LIFE-1"
    assert initial_link.status is WorkflowLinkStatus.WAITING

    # Step 2 inbound callback binds WorkflowLink, marks command terminal, and finalizes batch.
    raw_repo.seed_json(
        "ig_raw_hes_cb_1",
        {
            "source_system": "landis_gyr",
            "hes_vendor": "landis_gyr",
            "hes_command_id": "hes-async-MTR-LIFE-1",
            "status": "SUCCEEDED",
        },
        received_at=_NOW + timedelta(seconds=30),
    )
    cb_outcome = await activities.process_inbound_response(
        ProcessDisconnectResponseInput(
            child_workflow_id="wf-disc-resp-1",
            child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
            request=RemoteDisconnectResponseWorkflowInput(
                raw_event_id="ig_raw_hes_cb_1",
                trace_id="trace-resp-1",
                endpoint_slug="hes-disconnect-responses",
            ),
        )
    )
    assert cb_outcome.outcome == RemoteDisconnectInboundOutcome.SUCCESS.value
    assert cb_outcome.parent_workflow_id == "wf-disc-life-1"
    completed_link = link_repo.links[0]
    assert completed_link.status is WorkflowLinkStatus.COMPLETED
    saved_batch = await cmd_repo.get_batch_by_id(init_res.batch_id)
    assert saved_batch is not None and saved_batch.status is DeviceCommandBatchStatus.COMPLETED
    cmds = await cmd_repo.list_commands_by_batch(init_res.batch_id)
    assert cmds[0].status is DeviceCommandStatus.SUCCEEDED
    assert len(mdm_cb.deliveries) == 1

    # Duplicate callback after completion is suppressed as DUPLICATE_IGNORED.
    raw_repo.seed_json(
        "ig_raw_hes_cb_dup",
        {
            "source_system": "landis_gyr",
            "hes_vendor": "landis_gyr",
            "hes_command_id": "hes-async-MTR-LIFE-1",
            "status": "SUCCEEDED",
        },
        received_at=_NOW + timedelta(seconds=45),
    )
    dup_outcome = await activities.process_inbound_response(
        ProcessDisconnectResponseInput(
            child_workflow_id="wf-disc-resp-2",
            child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
            request=RemoteDisconnectResponseWorkflowInput(
                raw_event_id="ig_raw_hes_cb_dup",
                trace_id="trace-resp-2",
                endpoint_slug="hes-disconnect-responses",
            ),
        )
    )
    assert dup_outcome.outcome == RemoteDisconnectInboundOutcome.DUPLICATE_IGNORED.value
    assert len(mdm_cb.deliveries) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_disconnect_finalizer_marks_expired_correlation_terminal() -> None:
    corr_repo = _InMemoryCorrelationRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_exp_1",
        {
            "batch_id": "EXT-EXP-1",
            "source_system": "oracle_mdm",
            "commands": [{"meter_serial": "MTR-EXP-1", "account_number": "ACCT-9002"}],
        },
        received_at=_NOW,
    )
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        correlation_repo=corr_repo,
    )
    init_res = await activities.initialize_disconnect_batch(
        InitializeBatchRequestDto(
            workflow_id="wf-disc-exp-1",
            raw_event_id="ig_raw_exp_1",
            correlation_id="corr-exp-1",
            endpoint_slug="mdm-commands",
            now_utc=_NOW.isoformat(),
        )
    )
    await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=init_res.batch_id,
            policy_key=init_res.policy_key,
            correlation_id="corr-exp-1",
            now_utc=_NOW.isoformat(),
            finalization_reason=FinalizationReason.EXPIRED_BEFORE_WINDOW,
        )
    )
    active = await corr_repo.list_active_by_group_key(group_key="ACCT-9002", module_name="energy")
    assert active == ()
