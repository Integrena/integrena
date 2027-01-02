"""Unit tests for Filtered Bulk RawEventAudit Replay use cases (RP-04, RP-05)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta, timezone
from typing import cast

import pytest

from api.application.bulk_replay import (
    ExecuteBulkReplayCommand,
    ExecuteBulkReplayUseCase,
    PreviewBulkReplayUseCase,
)
from api.ports import PlatformOpsStorePort
from audit import OperatorAuditEntry, RawEventAudit, RawEventAuditQueryPort, RawEventStatus
from replay import (
    BulkReplayFilterDTO,
    RawEventReplayDispatcherPort,
    RawEventReplayReceipt,
    RawEventReplayRequest,
    ReplayAuditRecord,
    ReplayExecutionEngine,
    ReplayLedgerRepositoryPort,
    ReplayStage,
    ReplayStatus,
)
from seedwork import DomainError, Result

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _RecordingDispatcher:
    def __init__(self) -> None:
        self.requests: list[RawEventReplayRequest] = []

    async def replay_raw_event(
        self, request: RawEventReplayRequest
    ) -> Result[RawEventReplayReceipt, DomainError]:
        self.requests.append(request)
        return Result.ok(
            RawEventReplayReceipt(
                raw_event_id=request.raw_event_id,
                new_trace_id=request.new_trace_id,
                execution_engine=ReplayExecutionEngine.KAFKA_STREAM,
                destination=f"topic:0:{len(self.requests)}",
            )
        )


class _FakeRawEventQuery:
    def __init__(self, rows: tuple[RawEventAudit, ...]) -> None:
        self._rows = rows

    async def list_for_replay_filter(
        self,
        *,
        source_system: str | None = None,
        event_type: str | None = None,
        statuses: Sequence[RawEventStatus] = (RawEventStatus.QUARANTINED, RawEventStatus.FAILED),
        quarantine_reason_code: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 500,
    ) -> tuple[tuple[RawEventAudit, ...], int]:
        matched = [
            r
            for r in self._rows
            if r.status in statuses
            and (source_system is None or r.source_system == source_system)
            and (event_type is None or r.event_type == event_type)
            and (
                quarantine_reason_code is None or r.quarantine_reason_code == quarantine_reason_code
            )
            and (from_utc is None or r.received_at_utc >= from_utc)
            and (to_utc is None or r.received_at_utc <= to_utc)
        ]
        return (tuple(matched[:limit]), len(matched))


class _FakeOpsStore:
    def __init__(self) -> None:
        self.audit_entries: list[OperatorAuditEntry] = []

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        self.audit_entries.append(entry)
        return Result.ok(entry)


class _FakeReplayLedger:
    def __init__(self) -> None:
        self.by_idem: dict[str, ReplayAuditRecord] = {}
        self.by_id: dict[str, ReplayAuditRecord] = {}

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        return self.by_idem.get(idempotency_key)

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        self.by_idem[record.idempotency_key] = record
        self.by_id[record.id] = record
        return Result.ok(True)

    async def mark_status(
        self, replay_id: str, *, status: ReplayStatus, error_message: str | None = None
    ) -> None:
        rec = self.by_id[replay_id]
        rec.status = status
        rec.error_message = error_message


def _raw_event(eid: str) -> RawEventAudit:
    return RawEventAudit(
        id=eid,
        source_system="sap_cis",
        event_type="consumer.updated",
        trace_id=f"ig_trc_orig_{eid}",
        correlation_id=f"corr_{eid}",
        payload_sha256="c" * 64,
        payload_bytes=20,
        request_payload_json={"id": eid},
        status=RawEventStatus.QUARANTINED,
        quarantine_reason_code="SCHEMA_BUG",
        received_at_utc=_NOW,
    )


@pytest.mark.unit
async def test_bulk_replay_executes_rate_limited_with_idempotency_guard() -> None:
    rows = (_raw_event("ev1"), _raw_event("ev2"), _raw_event("ev3"))
    query = cast(RawEventAuditQueryPort, _FakeRawEventQuery(rows))
    replayer = _RecordingDispatcher()
    ops_store = _FakeOpsStore()
    ledger = _FakeReplayLedger()
    sleeps: list[float] = []

    async def _record_sleep(delay: float) -> None:
        sleeps.append(delay)

    filt = BulkReplayFilterDTO(
        target_stage=ReplayStage.QUARANTINE,
        source_system="sap_cis",
        quarantine_reason_code="SCHEMA_BUG",
        max_records=100,
        rate_limit_per_sec=50.0,
    )
    preview = (await PreviewBulkReplayUseCase(raw_event_query=query).execute(filt)).unwrap()
    assert preview.matched_count == 3
    assert preview.execution_engine is ReplayExecutionEngine.KAFKA_STREAM

    exec_uc = ExecuteBulkReplayUseCase(
        ops_store=cast(PlatformOpsStorePort, ops_store),
        raw_event_query=query,
        raw_event_replayer=cast(RawEventReplayDispatcherPort, replayer),
        replay_ledger=cast(ReplayLedgerRepositoryPort, ledger),
        clock=lambda: _NOW,
        sleeper=_record_sleep,
    )
    outcome = (
        await exec_uc.execute(
            ExecuteBulkReplayCommand(
                filter=filt,
                actor="ops_admin",
                reason="Schema bug fixed in INC-9901",
                idempotency_key="bulk-idem-1",
                tenant_id="tenant-alpha",
                app_slug="energy",
            )
        )
    ).unwrap()
    assert outcome.result.dispatched_count == 3
    assert outcome.result.status is ReplayStatus.COMPLETED
    assert len(ops_store.audit_entries) == 1
    assert len(sleeps) == 2
    assert [r.parent_trace_id for r in replayer.requests] == [
        "ig_trc_orig_ev1",
        "ig_trc_orig_ev2",
        "ig_trc_orig_ev3",
    ]
    assert all(r.tenant_id == "tenant-alpha" for r in replayer.requests)

    conflict = await exec_uc.execute(
        ExecuteBulkReplayCommand(
            filter=BulkReplayFilterDTO(target_stage=ReplayStage.QUARANTINE, source_system="other"),
            actor="ops_admin",
            reason="Different filter",
            idempotency_key="bulk-idem-1",
        )
    )
    assert conflict.is_err
    assert conflict.unwrap_err().code == "REPLAY_IDEMPOTENCY_CONFLICT"


@pytest.mark.unit
async def test_bulk_replay_rejects_excessive_duration_budget() -> None:
    rows = tuple(_raw_event(f"ev{i}") for i in range(25))
    ledger = _FakeReplayLedger()
    slow_res = await ExecuteBulkReplayUseCase(
        ops_store=cast(PlatformOpsStorePort, _FakeOpsStore()),
        raw_event_query=cast(RawEventAuditQueryPort, _FakeRawEventQuery(rows)),
        raw_event_replayer=cast(RawEventReplayDispatcherPort, _RecordingDispatcher()),
        replay_ledger=cast(ReplayLedgerRepositoryPort, ledger),
        clock=lambda: _NOW,
    ).execute(
        ExecuteBulkReplayCommand(
            filter=BulkReplayFilterDTO(
                target_stage=ReplayStage.QUARANTINE, max_records=25, rate_limit_per_sec=1.0
            ),
            actor="ops_admin",
            reason="Too slow for sync HTTP",
        )
    )
    assert slow_res.is_err
    assert slow_res.unwrap_err().code == "BULK_REPLAY_DURATION_EXCEEDS_LIMIT"
    assert ledger.by_id == {}


@pytest.mark.unit
async def test_bulk_replay_finalizes_ledger_on_cancellation() -> None:
    rows = (_raw_event("ev1"), _raw_event("ev2"), _raw_event("ev3"))
    ledger = _FakeReplayLedger()

    async def _cancel_on_sleep(_delay: float) -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await ExecuteBulkReplayUseCase(
            ops_store=cast(PlatformOpsStorePort, _FakeOpsStore()),
            raw_event_query=cast(RawEventAuditQueryPort, _FakeRawEventQuery(rows)),
            raw_event_replayer=cast(RawEventReplayDispatcherPort, _RecordingDispatcher()),
            replay_ledger=cast(ReplayLedgerRepositoryPort, ledger),
            clock=lambda: _NOW,
            sleeper=_cancel_on_sleep,
        ).execute(
            ExecuteBulkReplayCommand(
                filter=BulkReplayFilterDTO(
                    target_stage=ReplayStage.QUARANTINE, max_records=3, rate_limit_per_sec=50.0
                ),
                actor="ops_admin",
                reason="Cancelled mid-dispatch",
                idempotency_key="bulk-cancel-1",
            )
        )
    assert ledger.by_idem["bulk-cancel-1"].status is ReplayStatus.FAILED
    hit = (
        await ExecuteBulkReplayUseCase(
            ops_store=cast(PlatformOpsStorePort, _FakeOpsStore()),
            raw_event_query=cast(RawEventAuditQueryPort, _FakeRawEventQuery(rows)),
            raw_event_replayer=cast(RawEventReplayDispatcherPort, _RecordingDispatcher()),
            replay_ledger=cast(ReplayLedgerRepositoryPort, ledger),
            clock=lambda: _NOW,
        ).execute(
            ExecuteBulkReplayCommand(
                filter=BulkReplayFilterDTO(
                    target_stage=ReplayStage.QUARANTINE, max_records=3, rate_limit_per_sec=50.0
                ),
                actor="ops_admin",
                reason="Retry same key",
                idempotency_key="bulk-cancel-1",
            )
        )
    ).unwrap()
    assert hit.result.was_idempotency_hit is True
    assert hit.result.dispatched_count == 0
    assert hit.result.failed_count == 3


@pytest.mark.unit
def test_bulk_replay_filter_normalizes_utc_rejects_inverted_window() -> None:
    tz_plus2 = timezone(timedelta(hours=2))
    aware_start = datetime(2026, 6, 1, 12, 0, tzinfo=tz_plus2)
    aware_end = datetime(2026, 6, 1, 14, 0, tzinfo=tz_plus2)
    ok_filter = BulkReplayFilterDTO(
        target_stage=ReplayStage.QUARANTINE, from_utc=aware_start, to_utc=aware_end
    )
    assert ok_filter.from_utc == datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    assert ok_filter.to_utc == datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="timezone-aware"):
        BulkReplayFilterDTO(
            target_stage=ReplayStage.QUARANTINE, from_utc=datetime(2026, 6, 1, 10, 0)
        )
    with pytest.raises(ValueError, match="from_utc must be <= to_utc"):
        BulkReplayFilterDTO(
            target_stage=ReplayStage.QUARANTINE, from_utc=aware_end, to_utc=aware_start
        )
