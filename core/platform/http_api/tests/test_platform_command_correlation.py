"""Pure unit tests for http_api.PlatformCommandCorrelationResolver."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from correlation import CorrelationRepositoryPort, WorkflowCorrelation
from http_api import PlatformCommandCorrelationResolver
from seedwork import DomainError, JsonDict, Result

_NOW = datetime(2026, 6, 1, 16, 0, 0, tzinfo=UTC)


class _FakeCorrelationRepo(CorrelationRepositoryPort):
    def __init__(self) -> None:
        self.records: list[WorkflowCorrelation] = []
        self.late_calls: list[tuple[str, JsonDict | None]] = []

    async def register(
        self, correlation: WorkflowCorrelation
    ) -> Result[WorkflowCorrelation, DomainError]:
        self.records.append(correlation)
        return Result.ok(correlation)

    async def attach_secondary_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        secondary_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[WorkflowCorrelation | None, DomainError]:
        return Result.ok(None)

    async def mark_terminal(
        self,
        *,
        module_name: str,
        correlation_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        return Result.ok(False)

    async def get_by_id(self, correlation_id: str) -> WorkflowCorrelation | None:
        return next((r for r in self.records if r.id == correlation_id), None)

    async def find_by_key(
        self,
        *,
        correlation_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        for rec in self.records:
            if rec.correlation_key == correlation_key and rec.matches_scope(
                connection_id=connection_id, vendor=vendor
            ):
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
        for rec in self.records:
            if rec.secondary_key == secondary_key and rec.matches_scope(
                connection_id=connection_id, vendor=vendor
            ):
                return rec
        return None

    async def list_active_by_group_key(
        self,
        *,
        group_key: str,
        module_name: str | None = None,
        signal_name: str | None = None,
    ) -> tuple[WorkflowCorrelation, ...]:
        return tuple(r for r in self.records if r.group_key == group_key and not r.is_terminal)

    async def record_late_signal(
        self,
        *,
        correlation_id: str,
        payload: JsonDict | None = None,
        received_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        self.late_calls.append((correlation_id, payload))
        return Result.ok(True)

    async def prune_expired(
        self,
        *,
        cutoff_utc: datetime,
        batch_size: int = 1000,
    ) -> Result[int, DomainError]:
        return Result.ok(0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_resolver_matches_primary_key_with_connection_scope() -> None:
    repo = _FakeCorrelationRepo()
    rec = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-1",
        workflow_id="wf-1",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        connection_id="conn-a",
        clock=lambda: _NOW,
    )
    repo.records.append(rec)
    resolver = PlatformCommandCorrelationResolver(repository=repo)

    ok_target = await resolver.resolve_signal_targets(
        endpoint_slug="zonos-cb",
        bound_connection_id="conn-a",
        bound_vendor="zonos",
        signal_name="hes_command_result",
        correlation_value="cmd-1",
    )
    assert ok_target.workflow_ids == ("wf-1",)
    assert ok_target.matched_command_id == rec.id

    blocked = await resolver.resolve_signal_targets(
        endpoint_slug="zonos-cb",
        bound_connection_id="conn-b",
        bound_vendor="zonos",
        signal_name="hes_command_result",
        correlation_value="cmd-1",
    )
    assert blocked.workflow_ids == ()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_resolver_fans_out_group_signal() -> None:
    repo = _FakeCorrelationRepo()
    repo.records.extend(
        (
            WorkflowCorrelation.create(
                module_name="energy",
                correlation_key="cmd-1",
                group_key="acct-9",
                workflow_id="wf-a",
                workflow_type="energy.RemoteDisconnectBatchWorkflow",
                signal_name="payment_cleared",
                clock=lambda: _NOW,
            ),
            WorkflowCorrelation.create(
                module_name="energy",
                correlation_key="cmd-2",
                group_key="acct-9",
                workflow_id="wf-b",
                workflow_type="energy.RemoteDisconnectBatchWorkflow",
                signal_name="payment_cleared",
                clock=lambda: _NOW,
            ),
        )
    )
    resolver = PlatformCommandCorrelationResolver(
        repository=repo,
        group_signal_names=("payment_cleared",),
    )

    target = await resolver.resolve_signal_targets(
        endpoint_slug="cis-cb",
        bound_connection_id=None,
        bound_vendor="sap_isu",
        signal_name="payment_cleared",
        correlation_value="acct-9",
    )
    assert target.workflow_ids == ("wf-a", "wf-b")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_resolver_records_late_callback_payload() -> None:
    repo = _FakeCorrelationRepo()
    resolver = PlatformCommandCorrelationResolver(repository=repo)

    res = await resolver.record_late_callback(
        matched_command_id="corr_1",
        raw_event_id="evt_1",
        correlation_id="corr-xyz",
        received_at_utc=_NOW,
        bronze_uri="s3://bronze/late.json",
        parsed_payload={"status": "OK"},
    )
    assert res.is_ok and res.unwrap() is True
    assert len(repo.late_calls) == 1
    assert repo.late_calls[0][0] == "corr_1"
