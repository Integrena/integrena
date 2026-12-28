"""Unit & negative tests for WebhookDataStreamHandler (K-02, K-04, K-08, P-01, S-01, S-02, A-06)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    EntityRecordIngestorRegistry,
    ExecutionEngine,
    IngestedRecordRef,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncTriggerType,
)
from pubsub import DATA_WEBHOOK_INGRESS_TOPIC, ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError
from storage import ObjectStoragePort
from strace import TraceEvent, TraceRecordLink, TraceRecordLinkRepositoryPort, TraceRepositoryPort
from webhooks import DataWebhookEnvelope
from worker.stream_tenancy import TENANT_HEADER_NAME
from worker.webhook_stream import WebhookDataStreamHandler

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _FakeConnectionRepo:
    def __init__(self, conn: ConnectionSpec, entity: ConnectionEntityConfig) -> None:
        self._conn = conn
        self._entity = entity
        self.progress_deltas: list[int] = []

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._conn if connection_id == self._conn.id else None

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self._entity if entity_id == self._entity.id else None

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, synced_at_utc)
        self.progress_deltas.append(records_synced_delta)
        return Result.ok(self._entity)


class _FakeRawEventRepo:
    def __init__(self) -> None:
        self.by_id: dict[str, RawEventAudit] = {}

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        for ev in self.by_id.values():
            if ev.source_system == source_system and ev.external_dedup_key == external_dedup_key:
                return ev
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.by_id[event.id] = event
        return Result.ok(event)


class _FakeSyncRunRepo:
    def __init__(self) -> None:
        self.runs: list[SyncRun] = []

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs.append(run)
        return Result.ok(run)


class _FakeTraceRepo:
    def __init__(self) -> None:
        self.events: list[TraceEvent] = []

    async def save_trace_event(self, event: TraceEvent) -> Result[TraceEvent, DomainError]:
        self.events.append(event)
        return Result.ok(event)


class _FakeTraceLinkRepo:
    def __init__(self) -> None:
        self.links: list[TraceRecordLink] = []

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        self.links.extend(links)
        return Result.ok(len(links))


class _FakeObjectStorage:
    def __init__(self, get_result: Result[bytes, DomainError] | None = None) -> None:
        self._get_result = get_result

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        _ = uri
        assert self._get_result is not None
        return self._get_result


class _FakeIngestor:
    def __init__(self, *, fail_key: str | None = None, retryable_error: bool = False) -> None:
        self._fail_key = fail_key
        self._retryable = retryable_error
        self.ingested: list[JsonDict] = []

    @property
    def entity_type(self) -> str:
        return "SAMPLE_RECORD"

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]:
        _ = (correlation_id, now_utc, source_connection_id, source_event_id)
        ext_id = str(record.get("external_id", ""))
        if self._retryable:
            return Result.fail(
                TransientError(code="DB_DEADLOCK", message="Lock timeout", remediation_hint="Retry")
            )
        if self._fail_key is not None and ext_id == self._fail_key:
            return Result.fail(
                ValidationError(code="POISON_RECORD", message="Invalid", remediation_hint="Fix")
            )
        self.ingested.append(record)
        return Result.ok(IngestedRecordRef("sample_record", f"rec-{ext_id}", ext_id))


def _make_harness(
    *,
    fail_key: str | None = None,
    retryable_error: bool = False,
    object_storage: _FakeObjectStorage | None = None,
) -> tuple[
    WebhookDataStreamHandler,
    ConnectionSpec,
    ConnectionEntityConfig,
    _FakeRawEventRepo,
    _FakeSyncRunRepo,
    _FakeTraceRepo,
    _FakeTraceLinkRepo,
    _FakeIngestor,
]:
    conn = ConnectionSpec.create(
        slug="erp-stream",
        name="ERP Stream",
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
    raw_repo = _FakeRawEventRepo()
    run_repo = _FakeSyncRunRepo()
    trace_repo = _FakeTraceRepo()
    link_repo = _FakeTraceLinkRepo()
    ingestor = _FakeIngestor(fail_key=fail_key, retryable_error=retryable_error)
    handler = WebhookDataStreamHandler(
        connection_repo=cast("ConnectionRepositoryPort", _FakeConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", run_repo),
        raw_event_repo=cast("RawEventAuditRepositoryPort", raw_repo),
        entity_ingestors=EntityRecordIngestorRegistry((ingestor,)),
        object_storage=cast("ObjectStoragePort | None", object_storage),
        trace_repo=cast("TraceRepositoryPort", trace_repo),
        trace_record_link_repo=cast("TraceRecordLinkRepositoryPort", link_repo),
        clock=lambda: _NOW,
    )
    return handler, conn, entity, raw_repo, run_repo, trace_repo, link_repo, ingestor


def _frame(
    conn_id: str,
    entity_id: str,
    raw_body: bytes,
    *,
    offset: int = 0,
    trace_id: str = "ig_trc_1",
    dedup_key: str | None = None,
    bronze_uri: str | None = None,
    override_sha: str | None = None,
    tenant_id: str | None = None,
    header_tenant: str | None = None,
) -> ReceivedMessage:
    sha = override_sha or hashlib.sha256(raw_body).hexdigest()
    env = DataWebhookEnvelope.from_raw_bytes(
        trace_id=trace_id,
        correlation_id=f"corr-{offset}",
        endpoint_slug="erp-stream",
        event_name="record.updated",
        connection_id=conn_id,
        entity_id=entity_id,
        canonical_entity_type="SAMPLE_RECORD",
        external_dedup_key=dedup_key,
        payload_sha256=sha,
        raw_body=None if bronze_uri else raw_body,
        bronze_uri=bronze_uri,
        payload_bytes=len(raw_body),
        received_at_utc=_NOW,
        records_count=1,
        tenant_id=tenant_id,
    )
    headers = {TENANT_HEADER_NAME: header_tenant} if header_tenant is not None else {}
    return ReceivedMessage(
        topic=DATA_WEBHOOK_INGRESS_TOPIC,
        ack_token=f"ack-{offset}",
        key=env.partition_key,
        payload_bytes=env.to_wire_bytes(),
        headers=headers,
        timestamp_utc=_NOW,
        message_id=f"ev-{offset}",
        partition=0,
        offset=offset,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_persists_untouched_audit_stream_direct_run_a06() -> None:
    handler, conn, entity, raw_repo, run_repo, trace_repo, link_repo, ingestor = _make_harness()
    raw_bytes = b'{"external_id":"REC-1","name":"Alice"}'
    msg = _frame(conn.id, entity.id, raw_bytes, offset=1, trace_id="ig_trc_exact", dedup_key="dk-1")

    disp = await handler.handle_batch([msg])
    assert disp.verdict_for(msg) is ConsumerVerdict.ACK
    assert len(ingestor.ingested) == 1
    assert len(raw_repo.by_id) == 1
    saved_raw = next(iter(raw_repo.by_id.values()))
    assert saved_raw.payload_sha256 == hashlib.sha256(raw_bytes).hexdigest()
    assert saved_raw.status is RawEventStatus.NORMALIZED

    assert len(run_repo.runs) == 1
    run = run_repo.runs[0]
    assert run.execution_engine is ExecutionEngine.STREAM_DIRECT
    assert run.temporal_workflow_id is None
    assert run.trigger_type is SyncTriggerType.WEBHOOK
    assert run.status is SyncRunStatus.COMPLETED
    assert run.records_synced == 1
    assert len(link_repo.links) == 1
    assert link_repo.links[0].trace_id == "ig_trc_exact"
    assert len(trace_repo.events) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_isolates_poison_frame_in_500_batch_k02() -> None:
    handler, conn, entity, raw_repo, run_repo, _, _, ingestor = _make_harness(fail_key="REC-250")
    batch: list[ReceivedMessage] = []
    for i in range(500):
        body = json.dumps({"external_id": f"REC-{i}"}).encode()
        batch.append(_frame(conn.id, entity.id, body, offset=i, trace_id=f"ig_trc_{i}"))

    disp = await handler.handle_batch(batch)
    assert disp.verdict_for(batch[250]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(batch[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(batch[499]) is ConsumerVerdict.ACK
    assert len(ingestor.ingested) == 499
    assert run_repo.runs[0].status is SyncRunStatus.PARTIAL
    assert run_repo.runs[0].records_synced == 499
    assert run_repo.runs[0].records_failed == 1
    q_audits = [
        e
        for e in raw_repo.by_id.values()
        if e.status is RawEventStatus.QUARANTINED and e.event_type != "webhook.micro_batch"
    ]
    assert len(q_audits) == 1 and q_audits[0].quarantine_reason_code == "POISON_RECORD"
    rollups = [e for e in raw_repo.by_id.values() if e.event_type == "webhook.micro_batch"]
    assert len(rollups) == 1 and rollups[0].trace_id == run_repo.runs[0].trace_id
    assert rollups[0].request_payload_json is not None
    assert rollups[0].request_payload_json["quarantined_raw_event_ids"] == [q_audits[0].id]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_dedups_redelivered_frame_idempotently_k04() -> None:
    handler, conn, entity, _, _, _, _, ingestor = _make_harness()
    raw = b'{"external_id":"REC-DUP"}'
    m1 = _frame(conn.id, entity.id, raw, offset=1, trace_id="ig_trc_d1", dedup_key="same-key")
    m2 = _frame(conn.id, entity.id, raw, offset=2, trace_id="ig_trc_d2", dedup_key="same-key")
    assert (await handler.handle_batch([m1])).verdict_for(m1) is ConsumerVerdict.ACK
    assert (await handler.handle_batch([m2])).verdict_for(m2) is ConsumerVerdict.ACK
    assert len(ingestor.ingested) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_nacks_retryable_db_s3_errors_p01_s01_s02_k08() -> None:
    handler_db, conn, entity, _, _, _, _, _ = _make_harness(retryable_error=True)
    m_db = _frame(conn.id, entity.id, b'{"external_id":"REC-1"}', offset=1)
    assert (await handler_db.handle_batch([m_db])).verdict_for(m_db) is ConsumerVerdict.NACK

    s3_down = _FakeObjectStorage(
        get_result=Result.fail(
            TransientError(code="S3_DOWN", message="Down", remediation_hint="Retry")
        )
    )
    handler_s3, c2, e2, _, _, _, _, _ = _make_harness(object_storage=s3_down)
    m_s3 = _frame(
        c2.id, e2.id, b'{"external_id":"BIG-1"}', offset=2, bronze_uri="s3://bronze/big.json"
    )
    assert (await handler_s3.handle_batch([m_s3])).verdict_for(m_s3) is ConsumerVerdict.NACK

    s3_bad = _FakeObjectStorage(get_result=Result.ok(b'{"external_id":"TAMPERED"}'))
    handler_sha, c3, e3, _, _, _, _, _ = _make_harness(object_storage=s3_bad)
    m_sha = _frame(
        c3.id, e3.id, b'{"external_id":"ORIG"}', offset=3, bronze_uri="s3://bronze/o.json"
    )
    assert (await handler_sha.handle_batch([m_sha])).verdict_for(m_sha) is ConsumerVerdict.REJECT

    m_spoof = _frame(
        c3.id, e3.id, b'{"external_id":"REC-9"}', offset=4, tenant_id="evil", header_tenant="good"
    )
    assert (await handler_sha.handle_batch([m_spoof])).verdict_for(
        m_spoof
    ) is ConsumerVerdict.REJECT
