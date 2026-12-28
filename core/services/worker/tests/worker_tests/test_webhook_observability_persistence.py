"""Unit tests for webhook_stream._observability error handling and status transitions."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    IngestedRecordRef,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
)
from seedwork import DomainError, Result, TransientError, ValidationError
from strace import TraceEvent, TraceRecordLink, TraceRecordLinkRepositoryPort, TraceRepositoryPort
from worker.webhook_stream._observability import (
    finalize_webhook_batch_observability,
    mark_raw_event_failed,
    mark_raw_event_normalized,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _StubRawRepo:
    def __init__(self, *, save_err: DomainError | None = None) -> None:
        self._save_err = save_err

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        if self._save_err is not None:
            return Result.fail(self._save_err)
        return Result.ok(event)


class _StubConnRepo:
    def __init__(
        self, entity: ConnectionEntityConfig, *, progress_err: DomainError | None = None
    ) -> None:
        self._entity = entity
        self._progress_err = progress_err

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        if self._progress_err is not None:
            return Result.fail(self._progress_err)
        return Result.ok(self._entity)


class _StubRunRepo:
    def __init__(self, *, save_err: DomainError | None = None) -> None:
        self._save_err = save_err
        self.runs: list[SyncRun] = []

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        if self._save_err is not None:
            return Result.fail(self._save_err)
        self.runs.append(run)
        return Result.ok(run)


class _StubTraceRepo:
    def __init__(self, *, save_err: DomainError | None = None) -> None:
        self._save_err = save_err
        self.events: list[TraceEvent] = []

    async def save_trace_event(self, event: TraceEvent) -> Result[TraceEvent, DomainError]:
        if self._save_err is not None:
            return Result.fail(self._save_err)
        self.events.append(event)
        return Result.ok(event)


class _StubLinkRepo:
    def __init__(self, *, upsert_err: DomainError | None = None) -> None:
        self._upsert_err = upsert_err

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        if self._upsert_err is not None:
            return Result.fail(self._upsert_err)
        return Result.ok(len(links))


def _raw_event() -> RawEventAudit:
    payload = b'{"id": 1}'
    return RawEventAudit.received(
        source_system="erp-obs",
        event_type="record.updated",
        external_dedup_key=None,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
        payload_bytes=len(payload),
        trace_id="ig_trc_obs_1",
        correlation_id="corr-obs-1",
        http_status_code=202,
        request_payload_json={"id": 1},
        received_at_utc=_NOW,
    ).unwrap()


def _conn_and_entity() -> tuple[ConnectionSpec, ConnectionEntityConfig]:
    conn = ConnectionSpec.create(
        slug="erp-obs",
        name="ERP Obs",
        category="GENERIC",
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp.internal",
        now_utc=_NOW,
    ).unwrap()
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Records",
        canonical_entity_type="SAMPLE_RECORD",
        sync_mode=SyncMode.WEBHOOK,
        now_utc=_NOW,
    ).unwrap()
    return conn, entity


@pytest.mark.unit
@pytest.mark.asyncio
async def test_mark_raw_event_helpers_handle_invalid_transitions() -> None:
    terminal = _raw_event().mark_normalized(processed_at_utc=_NOW).unwrap()
    repo = cast("RawEventAuditRepositoryPort", _StubRawRepo())
    assert await mark_raw_event_normalized(repo, terminal, _NOW) is False
    assert await mark_raw_event_failed(repo, terminal, "already done", _NOW) is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_mark_raw_event_failed_propagates_retryable_flag() -> None:
    ev = _raw_event()
    retry_repo = cast(
        "RawEventAuditRepositoryPort",
        _StubRawRepo(
            save_err=TransientError(code="DB_LOCK", message="Lock", remediation_hint="Retry")
        ),
    )
    assert await mark_raw_event_failed(retry_repo, ev, "bad", _NOW) is True

    perm_repo = cast(
        "RawEventAuditRepositoryPort",
        _StubRawRepo(
            save_err=ValidationError(code="DB_CHECK", message="Bad", remediation_hint="Fix")
        ),
    )
    assert await mark_raw_event_failed(perm_repo, ev, "bad", _NOW) is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_finalize_observability_records_all_failed_batch_run() -> None:
    conn, entity = _conn_and_entity()
    run_repo = _StubRunRepo()
    trace_repo = _StubTraceRepo(
        save_err=ValidationError(
            code="TRACE_ERR", message="Trace write err", remediation_hint="Check"
        )
    )
    retry = await finalize_webhook_batch_observability(
        connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo(entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", run_repo),
        trace_repo=cast("TraceRepositoryPort", trace_repo),
        trace_record_link_repo=None,
        connection=conn,
        entity=entity,
        batch_trace_id="ig_trc_batch_fail",
        batch_corr_id="corr-fail",
        records_fetched=2,
        records_synced=0,
        records_failed=2,
        superseded_count=0,
        first_error="Validation failed",
        ingested_links=(),
        started_at_utc=_NOW,
        completed_at_utc=_NOW,
    )
    assert retry is False
    assert len(run_repo.runs) == 1
    assert run_repo.runs[0].status is SyncRunStatus.FAILED


@pytest.mark.unit
@pytest.mark.asyncio
async def test_finalize_observability_requests_nack_on_retryable_db_failures() -> None:
    conn, entity = _conn_and_entity()
    transient = TransientError(code="DB_TIMEOUT", message="Timeout", remediation_hint="Retry")
    ref = IngestedRecordRef("sample_record", "rec-1", "EXT-1")

    retry_run = await finalize_webhook_batch_observability(
        connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo(entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubRunRepo(save_err=transient)),
        trace_repo=None,
        trace_record_link_repo=None,
        connection=conn,
        entity=entity,
        batch_trace_id="ig_trc_retry_run",
        batch_corr_id="corr-1",
        records_fetched=1,
        records_synced=1,
        records_failed=0,
        superseded_count=0,
        first_error=None,
        ingested_links=(("ig_trc_1", ref),),
        started_at_utc=_NOW,
        completed_at_utc=_NOW,
    )
    assert retry_run is True

    retry_links = await finalize_webhook_batch_observability(
        connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo(entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubRunRepo()),
        trace_repo=None,
        trace_record_link_repo=cast(
            "TraceRecordLinkRepositoryPort", _StubLinkRepo(upsert_err=transient)
        ),
        connection=conn,
        entity=entity,
        batch_trace_id="ig_trc_retry_links",
        batch_corr_id="corr-2",
        records_fetched=1,
        records_synced=1,
        records_failed=0,
        superseded_count=0,
        first_error=None,
        ingested_links=(("ig_trc_2", ref),),
        started_at_utc=_NOW,
        completed_at_utc=_NOW,
    )
    assert retry_links is True

    retry_prog = await finalize_webhook_batch_observability(
        connection_repo=cast(
            "ConnectionRepositoryPort", _StubConnRepo(entity, progress_err=transient)
        ),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubRunRepo()),
        trace_repo=None,
        trace_record_link_repo=None,
        connection=conn,
        entity=entity,
        batch_trace_id="ig_trc_retry_prog",
        batch_corr_id="corr-3",
        records_fetched=1,
        records_synced=1,
        records_failed=0,
        superseded_count=0,
        first_error=None,
        ingested_links=(),
        started_at_utc=_NOW,
        completed_at_utc=_NOW,
    )
    assert retry_prog is True
