"""Pure unit tests for PlatformStreamCorrelationResolver using a typed in-memory fake."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from correlation import (
    CorrelationRepositoryPort,
    PlatformStreamCorrelationResolver,
    WorkflowCorrelation,
)
from database import DatabaseError
from seedwork import DomainError, JsonDict, Result, TransientError

_NOW = datetime(2026, 6, 1, 14, 0, 0, tzinfo=UTC)


class _InMemoryCorrelationRepo(CorrelationRepositoryPort):
    def __init__(self, *, fail_db: bool = False) -> None:
        self._items: dict[str, WorkflowCorrelation] = {}
        self._fail_db = fail_db
        self.late_calls: list[tuple[str, JsonDict | None]] = []

    def add_record(self, record: WorkflowCorrelation) -> None:
        self._items[record.id] = record

    async def register(
        self, correlation: WorkflowCorrelation
    ) -> Result[WorkflowCorrelation, DomainError]:
        self._items[correlation.id] = correlation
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
        return self._items.get(correlation_id)

    async def find_by_key(
        self,
        *,
        correlation_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        if self._fail_db:
            raise DatabaseError("simulated outage")
        for rec in self._items.values():
            if rec.correlation_key != correlation_key:
                continue
            if module_name is not None and rec.module_name != module_name:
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
        if self._fail_db:
            raise DatabaseError("simulated outage")
        for rec in self._items.values():
            if rec.secondary_key != secondary_key:
                continue
            if module_name is not None and rec.module_name != module_name:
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
        return ()

    async def record_late_signal(
        self,
        *,
        correlation_id: str,
        payload: JsonDict | None = None,
        received_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        if self._fail_db:
            raise DatabaseError("simulated write failure")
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
async def test_resolve_signal_target_matches_primary_key() -> None:
    repo = _InMemoryCorrelationRepo()
    rec = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-42",
        workflow_id="wf-42",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=lambda: _NOW,
    )
    repo.add_record(rec)
    resolver = PlatformStreamCorrelationResolver(repo, module_name="energy", clock=lambda: _NOW)

    res = await resolver.resolve_signal_target(correlation_key="cmd-42", payload={})
    assert res.is_ok
    target = res.unwrap()
    assert target is not None
    assert target.workflow_id == "wf-42"
    assert target.record_id == rec.id
    assert target.is_terminal is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_signal_target_falls_back_to_secondary_key() -> None:
    repo = _InMemoryCorrelationRepo()
    rec = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-42",
        secondary_key="ext-900",
        vendor="zonos",
        workflow_id="wf-900",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=lambda: _NOW,
    )
    repo.add_record(rec)
    resolver = PlatformStreamCorrelationResolver(
        repo,
        module_name="energy",
        fallback_key_paths=("meta.vendor_cmd_id",),
        vendor_key_path="hes_vendor",
        clock=lambda: _NOW,
    )

    res = await resolver.resolve_signal_target(
        correlation_key="unknown-key",
        payload={"hes_vendor": "zonos", "meta": {"vendor_cmd_id": "ext-900"}},
    )
    assert res.is_ok
    target = res.unwrap()
    assert target is not None
    assert target.workflow_id == "wf-900"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_signal_target_returns_transient_error_on_db_failure() -> None:
    repo = _InMemoryCorrelationRepo(fail_db=True)
    resolver = PlatformStreamCorrelationResolver(repo, module_name="energy", clock=lambda: _NOW)

    res = await resolver.resolve_signal_target(correlation_key="cmd-1", payload={})
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_late_signal_persists_payload() -> None:
    repo = _InMemoryCorrelationRepo()
    resolver = PlatformStreamCorrelationResolver(repo, module_name="energy", clock=lambda: _NOW)

    res = await resolver.record_late_signal(record_id="corr_1", payload={"code": "LATE"})
    assert res.is_ok
    assert repo.late_calls == [("corr_1", {"code": "LATE"})]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_late_signal_fails_closed_on_db_error() -> None:
    repo = _InMemoryCorrelationRepo(fail_db=True)
    resolver = PlatformStreamCorrelationResolver(repo, module_name="energy", clock=lambda: _NOW)

    res = await resolver.record_late_signal(record_id="corr_1", payload={"code": "LATE"})
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)
