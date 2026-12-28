"""Unit tests for webhook_stream._observability batch persistence & error handling."""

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
)
from pubsub import ConsumerVerdict
from seedwork import DomainError, Result, TransientError, ValidationError
from strace import (
    TraceEvent,
    TraceEventType,
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    TraceRepositoryPort,
)
from webhooks import DataWebhookEnvelope
from worker.webhook_stream._audit_loader import FramePrepStatus, PreparedWebhookFrame
from worker.webhook_stream._observability import (
    QuarantinedFrameFailure,
    finalize_frame_audits,
    finalize_webhook_stream_observability,
    transition_raw_event_normalized,
    transition_raw_event_quarantined,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _StubRawRepo:
    def __init__(self, *, save_err: DomainError | None = None) -> None:
        self._save_err = save_err
        self.saved_batches: list[list[RawEventAudit]] = []

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        if self._save_err is not None:
            return Result.fail(self._save_err)
        self.saved_batches.append(list(events))
        return Result.ok(len(events))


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


class _StubTraceRepo:
    def __init__(self, *, raise_exc: Exception | None = None) -> None:
        self._raise_exc = raise_exc
        self.events: list[TraceEvent] = []
        self.batch_calls = 0

    async def save_all_trace_events(self, events: Sequence[TraceEvent]) -> None:
        self.batch_calls += 1
        if self._raise_exc is not None:
            raise self._raise_exc
        self.events.extend(events)


class _StubLinkRepo:
    def __init__(self, *, upsert_err: DomainError | None = None) -> None:
        self._upsert_err = upsert_err
        self.links: list[TraceRecordLink] = []

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        if self._upsert_err is not None:
            return Result.fail(self._upsert_err)
        self.links.extend(links)
        return Result.ok(len(links))


def _raw_event(trace_id: str = "ig_trc_obs_1") -> RawEventAudit:
    payload = b'{"id": 1}'
    return RawEventAudit.received(
        source_system="erp-obs",
        event_type="record.updated",
        external_dedup_key=None,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
        payload_bytes=len(payload),
        trace_id=trace_id,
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


def _prepared_frame(
    conn: ConnectionSpec, entity: ConnectionEntityConfig, *, ack_token: str, trace_id: str
) -> PreparedWebhookFrame:
    raw = b'{"id": 1}'
    env = DataWebhookEnvelope.from_raw_bytes(
        trace_id=trace_id,
        correlation_id=f"corr-{ack_token}",
        endpoint_slug=conn.slug,
        event_name="record.updated",
        connection_id=conn.id,
        entity_id=entity.id,
        canonical_entity_type=entity.canonical_entity_type,
        external_dedup_key=None,
        payload_sha256=hashlib.sha256(raw).hexdigest(),
        raw_body=raw,
        bronze_uri=None,
        payload_bytes=len(raw),
        received_at_utc=_NOW,
        records_count=1,
    )
    return PreparedWebhookFrame(
        status=FramePrepStatus.READY,
        ack_token=ack_token,
        envelope=env,
        raw_event=_raw_event(trace_id),
        records=({"id": 1},),
    )


@pytest.mark.unit
def test_transition_helpers_handle_invalid_transitions() -> None:
    terminal = _raw_event().mark_normalized(processed_at_utc=_NOW).unwrap()
    failure = QuarantinedFrameFailure(
        reason_code="ALREADY_DONE", message="already done", remediation_hint="none"
    )
    assert transition_raw_event_normalized(terminal, _NOW) is None
    assert transition_raw_event_quarantined(terminal, failure, _NOW) is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_finalize_frame_audits_propagates_retryable_flag() -> None:
    conn, entity = _conn_and_entity()
    f_ok = _prepared_frame(conn, entity, ack_token="ack-1", trace_id="ig_trc_1")
    f_bad = _prepared_frame(conn, entity, ack_token="ack-2", trace_id="ig_trc_2")
    failure = QuarantinedFrameFailure(
        reason_code="BAD_FIELD", message="bad", remediation_hint="fix", record_key="K-1"
    )
    verdicts: dict[str, ConsumerVerdict] = {}

    retry_repo = cast(
        "RawEventAuditRepositoryPort",
        _StubRawRepo(
            save_err=TransientError(code="DB_LOCK", message="Lock", remediation_hint="Retry")
        ),
    )
    assert (
        await finalize_frame_audits(
            raw_event_repo=retry_repo,
            ready_frames=(f_ok, f_bad),
            quarantined_by_token={"ack-2": failure},
            verdicts=verdicts,
            now_utc=_NOW,
        )
        is True
    )
    assert verdicts == {"ack-1": ConsumerVerdict.ACK, "ack-2": ConsumerVerdict.REJECT}

    perm_repo = cast(
        "RawEventAuditRepositoryPort",
        _StubRawRepo(
            save_err=ValidationError(code="DB_CHECK", message="Bad", remediation_hint="Fix")
        ),
    )
    assert (
        await finalize_frame_audits(
            raw_event_repo=perm_repo,
            ready_frames=(f_ok,),
            quarantined_by_token={},
            verdicts={},
            now_utc=_NOW,
        )
        is False
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_finalize_stream_observability_batches_per_webhook_traces_without_runs() -> None:
    conn, entity = _conn_and_entity()
    f_ok = _prepared_frame(conn, entity, ack_token="ack-1", trace_id="ig_trc_ok")
    f_bad = _prepared_frame(conn, entity, ack_token="ack-2", trace_id="ig_trc_bad")
    trace_repo = _StubTraceRepo()
    link_repo = _StubLinkRepo()
    ref = IngestedRecordRef("sample_record", "rec-1", "EXT-1")
    failure = QuarantinedFrameFailure(
        reason_code="MISSING_KEY", message="Missing key", remediation_hint="Provide key"
    )

    retry = await finalize_webhook_stream_observability(
        connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo(entity)),
        trace_repo=cast("TraceRepositoryPort", trace_repo),
        trace_record_link_repo=cast("TraceRecordLinkRepositoryPort", link_repo),
        connection=conn,
        entity=entity,
        ready_frames=(f_ok, f_bad),
        quarantined_by_token={"ack-2": failure},
        ingested_links=(("ig_trc_ok", ref), ("ig_trc_ok", ref)),
        records_synced=1,
        completed_at_utc=_NOW,
    )
    assert retry is False
    assert len(link_repo.links) == 1
    assert trace_repo.batch_calls == 1
    assert [(ev.trace_id, ev.event_type) for ev in trace_repo.events] == [
        ("ig_trc_ok", TraceEventType.COMPLETED.value),
        ("ig_trc_bad", TraceEventType.FAILED.value),
    ]
    assert trace_repo.events[1].metadata is not None
    assert trace_repo.events[1].metadata["quarantine_reason_code"] == "MISSING_KEY"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_finalize_stream_observability_requests_nack_on_retryable_db_failures() -> None:
    conn, entity = _conn_and_entity()
    frame = _prepared_frame(conn, entity, ack_token="ack-1", trace_id="ig_trc_1")
    transient = TransientError(code="DB_TIMEOUT", message="Timeout", remediation_hint="Retry")
    ref = IngestedRecordRef("sample_record", "rec-1", "EXT-1")

    retry_links = await finalize_webhook_stream_observability(
        connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo(entity)),
        trace_repo=None,
        trace_record_link_repo=cast(
            "TraceRecordLinkRepositoryPort", _StubLinkRepo(upsert_err=transient)
        ),
        connection=conn,
        entity=entity,
        ready_frames=(frame,),
        quarantined_by_token={},
        ingested_links=(("ig_trc_1", ref),),
        records_synced=1,
        completed_at_utc=_NOW,
    )
    assert retry_links is True

    retry_prog = await finalize_webhook_stream_observability(
        connection_repo=cast(
            "ConnectionRepositoryPort", _StubConnRepo(entity, progress_err=transient)
        ),
        trace_repo=cast(
            "TraceRepositoryPort", _StubTraceRepo(raise_exc=RuntimeError("trace down"))
        ),
        trace_record_link_repo=None,
        connection=conn,
        entity=entity,
        ready_frames=(frame,),
        quarantined_by_token={},
        ingested_links=(),
        records_synced=1,
        completed_at_utc=_NOW,
    )
    assert retry_prog is True
