"""Unit tests for webhook_stream._audit_loader edge cases, S3 spill, and conflict recovery."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from seedwork import ConflictError, DomainError, Result, TransientError, ValidationError
from storage import ObjectStoragePort, StorageLayer
from webhooks import DataWebhookEnvelope
from worker.webhook_stream._audit_loader import FramePrepStatus, prepare_and_audit_frame

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _FakeStorage:
    def __init__(
        self,
        *,
        get_err: DomainError | None = None,
        put_err: DomainError | None = None,
        stored: dict[str, bytes] | None = None,
    ) -> None:
        self._get_err = get_err
        self._put_err = put_err
        self.stored: dict[str, bytes] = dict(stored or {})

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]:
        if self._get_err is not None:
            return Result.fail(self._get_err)
        data = self.stored.get(uri)
        if data is None:
            return Result.fail(
                ValidationError(code="NOT_FOUND", message="Missing", remediation_hint="Check URI")
            )
        return Result.ok(data)

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str,
        content_type: str,
        partition_date_utc: datetime,
    ) -> Result[str, DomainError]:
        _ = (layer, content_type, partition_date_utc)
        if self._put_err is not None:
            return Result.fail(self._put_err)
        uri = f"s3://bronze/{stream_name}/{batch_id}.{extension}"
        self.stored[uri] = data
        return Result.ok(uri)


class _FakeRawRepo:
    def __init__(
        self,
        *,
        save_err: DomainError | None = None,
        raced_existing: RawEventAudit | None = None,
    ) -> None:
        self._save_err = save_err
        self._raced_existing = raced_existing
        self._lookup_calls = 0
        self.saved: list[RawEventAudit] = []

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        self._lookup_calls += 1
        if self._lookup_calls >= 2:
            return self._raced_existing
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        if self._save_err is not None:
            return Result.fail(self._save_err)
        self.saved.append(event)
        return Result.ok(event)


def _envelope(
    raw: bytes,
    *,
    bronze_uri: str | None = None,
    dedup_key: str | None = None,
) -> DataWebhookEnvelope:
    return DataWebhookEnvelope.from_raw_bytes(
        trace_id="ig_trc_loader_1",
        correlation_id="corr-loader-1",
        endpoint_slug="erp-loader",
        event_name="record.updated",
        connection_id="ig_con_loader_1",
        entity_id="ig_cen_loader_1",
        canonical_entity_type="SAMPLE_RECORD",
        external_dedup_key=dedup_key,
        payload_sha256=hashlib.sha256(raw).hexdigest(),
        raw_body=None if bronze_uri is not None else raw,
        bronze_uri=bronze_uri,
        payload_bytes=len(raw),
        received_at_utc=_NOW,
        records_count=1,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_extracts_top_level_json_array_payload() -> None:
    raw = json.dumps([{"external_id": "A-1"}, {"external_id": "A-2"}]).encode()
    repo = _FakeRawRepo()
    prep = await prepare_and_audit_frame(
        ack_token="ack-arr",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", repo),
        object_storage=None,
        now_utc=_NOW,
    )
    assert prep.status is FramePrepStatus.READY
    assert len(prep.records) == 2
    assert repo.saved[0].request_payload_json == {
        "records": [{"external_id": "A-1"}, {"external_id": "A-2"}]
    }


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_rejects_invalid_json_shapes() -> None:
    repo = _FakeRawRepo()
    for bad_raw in (b"not-json", b"[1, 2, 3]", b'{"records": ["bad"]}', b'"scalar"'):
        prep = await prepare_and_audit_frame(
            ack_token="ack-bad",
            envelope=_envelope(bad_raw),
            raw_event_repo=cast("RawEventAuditRepositoryPort", repo),
            object_storage=None,
            now_utc=_NOW,
        )
        assert prep.status is FramePrepStatus.REJECT_DLQ


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_spills_large_inline_payload_to_bronze() -> None:
    raw = json.dumps({"external_id": "BIG-1", "blob": "x" * 110_000}).encode()
    storage = _FakeStorage()
    repo = _FakeRawRepo()
    prep = await prepare_and_audit_frame(
        ack_token="ack-big",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", repo),
        object_storage=cast("ObjectStoragePort", storage),
        now_utc=_NOW,
    )
    assert prep.status is FramePrepStatus.READY
    assert prep.raw_event is not None
    assert prep.raw_event.bronze_uri is not None
    assert prep.raw_event.bronze_uri in storage.stored


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_nacks_large_inline_without_object_storage() -> None:
    raw = json.dumps({"external_id": "BIG-2", "blob": "x" * 110_000}).encode()
    prep = await prepare_and_audit_frame(
        ack_token="ack-no-s3",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _FakeRawRepo()),
        object_storage=None,
        now_utc=_NOW,
    )
    assert prep.status is FramePrepStatus.RETRY_NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_maps_bronze_spill_errors_to_nack_or_reject() -> None:
    raw = json.dumps({"external_id": "BIG-3", "blob": "x" * 110_000}).encode()
    retry_storage = _FakeStorage(
        put_err=TransientError(code="S3_DOWN", message="Retry", remediation_hint="Retry")
    )
    nack_prep = await prepare_and_audit_frame(
        ack_token="ack-s3-retry",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _FakeRawRepo()),
        object_storage=cast("ObjectStoragePort", retry_storage),
        now_utc=_NOW,
    )
    assert nack_prep.status is FramePrepStatus.RETRY_NACK

    perm_storage = _FakeStorage(
        put_err=ValidationError(code="S3_DENIED", message="Denied", remediation_hint="Fix IAM")
    )
    rej_prep = await prepare_and_audit_frame(
        ack_token="ack-s3-perm",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _FakeRawRepo()),
        object_storage=cast("ObjectStoragePort", perm_storage),
        now_utc=_NOW,
    )
    assert rej_prep.status is FramePrepStatus.REJECT_DLQ


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_handles_bronze_fetch_missing_storage_or_permanent_error() -> None:
    raw = b'{"external_id": "BRZ-1"}'
    env = _envelope(raw, bronze_uri="s3://bronze/test.json")

    no_storage = await prepare_and_audit_frame(
        ack_token="ack-brz-1",
        envelope=env,
        raw_event_repo=cast("RawEventAuditRepositoryPort", _FakeRawRepo()),
        object_storage=None,
        now_utc=_NOW,
    )
    assert no_storage.status is FramePrepStatus.RETRY_NACK

    perm_err = _FakeStorage(
        get_err=ValidationError(code="S3_MISSING", message="Gone", remediation_hint="Check key")
    )
    rejected = await prepare_and_audit_frame(
        ack_token="ack-brz-2",
        envelope=env,
        raw_event_repo=cast("RawEventAuditRepositoryPort", _FakeRawRepo()),
        object_storage=cast("ObjectStoragePort", perm_err),
        now_utc=_NOW,
    )
    assert rejected.status is FramePrepStatus.REJECT_DLQ


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_resolves_save_conflict_race_by_status() -> None:
    raw = b'{"external_id": "RACE-1"}'
    conflict = ConflictError(code="DUP", message="Conflict", remediation_hint="Dedup")
    raced_received = RawEventAudit.received(
        source_system="erp-loader",
        event_type="record.updated",
        external_dedup_key="dk-race",
        payload_sha256=hashlib.sha256(raw).hexdigest(),
        payload_bytes=len(raw),
        trace_id="ig_trc_loader_1",
        correlation_id="corr-loader-1",
        http_status_code=202,
        request_payload_json={"external_id": "RACE-1"},
        received_at_utc=_NOW,
    ).unwrap()

    resumed = await prepare_and_audit_frame(
        ack_token="ack-race-1",
        envelope=_envelope(raw, dedup_key="dk-race"),
        raw_event_repo=cast(
            "RawEventAuditRepositoryPort",
            _FakeRawRepo(save_err=conflict, raced_existing=raced_received),
        ),
        object_storage=None,
        now_utc=_NOW,
    )
    assert resumed.status is FramePrepStatus.READY
    assert resumed.raw_event is not None
    assert resumed.raw_event.status is RawEventStatus.RECEIVED

    raced_done = raced_received.mark_normalized(processed_at_utc=_NOW).unwrap()
    deduped = await prepare_and_audit_frame(
        ack_token="ack-race-2",
        envelope=_envelope(raw, dedup_key="dk-race"),
        raw_event_repo=cast(
            "RawEventAuditRepositoryPort",
            _FakeRawRepo(save_err=conflict, raced_existing=raced_done),
        ),
        object_storage=None,
        now_utc=_NOW,
    )
    assert deduped.status is FramePrepStatus.DUPLICATE_ACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_audit_loader_maps_save_errors_to_nack_or_reject() -> None:
    raw = b'{"external_id": "ERR-1"}'
    nack_repo = _FakeRawRepo(
        save_err=TransientError(code="DB_BUSY", message="Busy", remediation_hint="Retry")
    )
    nack_prep = await prepare_and_audit_frame(
        ack_token="ack-save-1",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", nack_repo),
        object_storage=None,
        now_utc=_NOW,
    )
    assert nack_prep.status is FramePrepStatus.RETRY_NACK

    rej_repo = _FakeRawRepo(
        save_err=ValidationError(code="DB_SCHEMA", message="Invalid", remediation_hint="Fix")
    )
    rej_prep = await prepare_and_audit_frame(
        ack_token="ack-save-2",
        envelope=_envelope(raw),
        raw_event_repo=cast("RawEventAuditRepositoryPort", rej_repo),
        object_storage=None,
        now_utc=_NOW,
    )
    assert rej_prep.status is FramePrepStatus.REJECT_DLQ
