"""Regression tests for WebhookDataStreamHandler recovery, poison fallback, and tenant anti-spoofing."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    EntityRecordIngestorRegistry,
    IngestedRecordRef,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
)
from pubsub import (
    DATA_WEBHOOK_INGRESS_TOPIC,
    KAFKA_TENANT_ID_HEADER,
    ConsumerVerdict,
    ReceivedMessage,
)
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError
from webhooks import DataWebhookEnvelope
from worker.webhook_stream import WebhookDataStreamHandler

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _StubConnRepo:
    def __init__(self, conn: ConnectionSpec, entity: ConnectionEntityConfig) -> None:
        self._conn = conn
        self._entity = entity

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
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        return Result.ok(self._entity)


class _StubRawRepo:
    def __init__(self, *, fail_normalized_save: bool = False) -> None:
        self.by_id: dict[str, RawEventAudit] = {}
        self._fail_normalized_save = fail_normalized_save

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        for ev in self.by_id.values():
            if ev.source_system == source_system and ev.external_dedup_key == external_dedup_key:
                return ev
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        if self._fail_normalized_save and event.status is RawEventStatus.NORMALIZED:
            return Result.fail(
                TransientError(
                    code="DB_WRITE_TIMEOUT",
                    message="Audit update timed out",
                    remediation_hint="Retry",
                )
            )
        self.by_id[event.id] = event
        return Result.ok(event)


class _StubSyncRunRepo:
    def __init__(self) -> None:
        self.runs: list[SyncRun] = []

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs.append(run)
        return Result.ok(run)


class _FlakyThenHealthyIngestor:
    def __init__(
        self, *, fail_transient_once: bool = False, poison_name: str | None = None
    ) -> None:
        self._fail_once = fail_transient_once
        self._poison_name = poison_name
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
        if self._fail_once:
            self._fail_once = False
            return Result.fail(
                TransientError(
                    code="DB_DEADLOCK", message="Temporary lock", remediation_hint="Retry"
                )
            )
        if self._poison_name is not None and record.get("name") == self._poison_name:
            return Result.fail(
                ValidationError(code="POISON_NAME", message="Bad name", remediation_hint="Fix name")
            )
        self.ingested.append(record)
        ext = str(record.get("external_id", "unknown"))
        return Result.ok(IngestedRecordRef("sample_record", f"rec-{ext}", ext))


def _make_setup(
    ingestor: _FlakyThenHealthyIngestor,
    *,
    fail_normalized_save: bool = False,
) -> tuple[WebhookDataStreamHandler, ConnectionSpec, ConnectionEntityConfig, _StubRawRepo]:
    conn = ConnectionSpec.create(
        slug="erp-recovery",
        name="ERP Recovery",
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
    raw_repo = _StubRawRepo(fail_normalized_save=fail_normalized_save)
    handler = WebhookDataStreamHandler(
        connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        raw_event_repo=cast("RawEventAuditRepositoryPort", raw_repo),
        entity_ingestors=EntityRecordIngestorRegistry((ingestor,)),
        clock=lambda: _NOW,
    )
    return handler, conn, entity, raw_repo


def _frame(
    conn_id: str,
    entity_id: str,
    payload: JsonDict,
    *,
    offset: int,
    dedup_key: str | None = None,
    tenant_id: str | None = None,
    header_tenant: str | None = None,
) -> ReceivedMessage:
    raw = json.dumps(payload).encode()
    env = DataWebhookEnvelope.from_raw_bytes(
        trace_id=f"ig_trc_{offset}",
        correlation_id=f"corr-{offset}",
        endpoint_slug="erp-recovery",
        event_name="record.updated",
        connection_id=conn_id,
        entity_id=entity_id,
        canonical_entity_type="SAMPLE_RECORD",
        external_dedup_key=dedup_key,
        payload_sha256=hashlib.sha256(raw).hexdigest(),
        raw_body=raw,
        bronze_uri=None,
        payload_bytes=len(raw),
        received_at_utc=_NOW,
        records_count=1,
        tenant_id=tenant_id,
    )
    headers = {KAFKA_TENANT_ID_HEADER: header_tenant} if header_tenant is not None else {}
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
async def test_stream_handler_resumes_received_raw_event_after_transient_nack() -> None:
    ingestor = _FlakyThenHealthyIngestor(fail_transient_once=True)
    handler, conn, entity, raw_repo = _make_setup(ingestor)
    msg = _frame(conn.id, entity.id, {"external_id": "R-1"}, offset=1, dedup_key="dk-retry")

    # First attempt persists RawEventAudit(RECEIVED), then fails with transient DB error -> NACK.
    first_disp = await handler.handle_batch([msg])
    assert first_disp.verdict_for(msg) is ConsumerVerdict.NACK
    assert len(raw_repo.by_id) == 1
    assert next(iter(raw_repo.by_id.values())).status is RawEventStatus.RECEIVED
    assert ingestor.ingested == []

    # Kafka redelivers exact same frame: handler MUST resume ingestion instead of silently ACKing!
    second_disp = await handler.handle_batch([msg])
    assert second_disp.verdict_for(msg) is ConsumerVerdict.ACK
    assert len(raw_repo.by_id) == 1
    assert next(iter(raw_repo.by_id.values())).status is RawEventStatus.NORMALIZED
    assert len(ingestor.ingested) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_falls_back_to_prior_valid_frame_when_coalesced_winner_poison() -> (
    None
):
    ingestor = _FlakyThenHealthyIngestor(poison_name="POISON")
    handler, conn, entity, raw_repo = _make_setup(ingestor)
    f_valid = _frame(
        conn.id,
        entity.id,
        {"external_id": "R-HOT", "name": "Alice", "updated_at_utc": _NOW.isoformat()},
        offset=1,
    )
    f_poison = _frame(
        conn.id,
        entity.id,
        {
            "external_id": "R-HOT",
            "name": "POISON",
            "updated_at_utc": (_NOW + timedelta(seconds=5)).isoformat(),
        },
        offset=2,
    )

    disp = await handler.handle_batch([f_valid, f_poison])
    assert disp.verdict_for(f_poison) is ConsumerVerdict.REJECT
    assert disp.verdict_for(f_valid) is ConsumerVerdict.ACK
    assert [r["name"] for r in ingestor.ingested] == ["Alice"]
    individual = [ev for ev in raw_repo.by_id.values() if ev.event_type != "webhook.micro_batch"]
    statuses = sorted(ev.status.value for ev in individual)
    assert statuses == [RawEventStatus.NORMALIZED.value, RawEventStatus.QUARANTINED.value]
    quarantined = [ev for ev in individual if ev.status is RawEventStatus.QUARANTINED]
    assert quarantined[0].quarantine_reason_code == "POISON_NAME"
    rollups = [ev for ev in raw_repo.by_id.values() if ev.event_type == "webhook.micro_batch"]
    assert len(rollups) == 1
    assert rollups[0].request_payload_json is not None
    assert rollups[0].request_payload_json["quarantined_raw_event_ids"] == [quarantined[0].id]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_rejects_missing_envelope_tenant_when_header_present() -> None:
    ingestor = _FlakyThenHealthyIngestor()
    handler, conn, entity, _ = _make_setup(ingestor)
    spoofed = _frame(
        conn.id,
        entity.id,
        {"external_id": "R-SPOOF"},
        offset=1,
        tenant_id=None,
        header_tenant="tenant-good",
    )
    disp = await handler.handle_batch([spoofed])
    assert disp.verdict_for(spoofed) is ConsumerVerdict.REJECT
    assert ingestor.ingested == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_handler_nacks_on_retryable_audit_status_save_error() -> None:
    ingestor = _FlakyThenHealthyIngestor()
    handler, conn, entity, _ = _make_setup(ingestor, fail_normalized_save=True)
    msg = _frame(conn.id, entity.id, {"external_id": "R-AUDIT"}, offset=1)
    disp = await handler.handle_batch([msg])
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK
