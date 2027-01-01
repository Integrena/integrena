"""Unit tests for Root-1 ingress.command_ingress audit recording & Bronze spill."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from audit.stream_archive.ports import ColdBundleAttachment
from ingress import record_command_intake_audit
from seedwork import DomainError, JsonDict, JsonValue, Result
from storage.adapters.filesystem import FileSystemObjectStorage

_T0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)


class _InMemoryRawEventAuditRepo(RawEventAuditRepositoryPort):
    def __init__(self) -> None:
        self.saved: list[RawEventAudit] = []

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        for ev in self.saved:
            if ev.id == event_id:
                return ev
        return None

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        for ev in self.saved:
            if ev.payload_sha256 == payload_sha256:
                return ev
        return None

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.saved.append(event)
        return Result.ok(event)

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        self.saved.extend(events)
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachment]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_command_intake_audit_stores_inline_payload_below_limit(
    tmp_path: Path,
) -> None:
    repo = _InMemoryRawEventAuditRepo()
    storage = FileSystemObjectStorage(tmp_path)
    raw_body: JsonDict = {"batchId": "EXT-1", "items": ["A", "B"]}
    preview: JsonDict = {"status": "ACCEPTED", "batchId": "ig_bat_1"}

    saved_id = await record_command_intake_audit(
        raw_event_repo=repo,
        object_storage=storage,
        stream_name="bulk_cmd_intake",
        batch_id="ig_bat_1",
        source_system="mdm_app",
        event_type="bulk.command.request",
        trace_id="ig_trc_1",
        correlation_id="EXT-1",
        raw_body=raw_body,
        response_preview=preview,
        now_utc=_T0,
    )

    assert saved_id is not None
    assert len(repo.saved) == 1
    ev = repo.saved[0]
    assert ev.id == saved_id
    assert ev.status is RawEventStatus.NORMALIZED
    assert ev.request_payload_json == raw_body
    assert ev.response_payload_json == preview
    assert ev.bronze_uri is None
    assert ev.http_status_code == 202


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_command_intake_audit_spills_oversized_payload_to_bronze(
    tmp_path: Path,
) -> None:
    repo = _InMemoryRawEventAuditRepo()
    storage = FileSystemObjectStorage(tmp_path)
    oversized_items: list[JsonValue] = [
        f"ITEM-{i:06d}" for i in range((INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES // 10) + 500)
    ]
    raw_body: JsonDict = {"batchId": "EXT-BIG", "items": oversized_items}

    saved_id = await record_command_intake_audit(
        raw_event_repo=repo,
        object_storage=storage,
        stream_name="bulk_cmd_intake",
        batch_id="ig_bat_big",
        source_system="mdm_app",
        event_type="bulk.command.request",
        trace_id="ig_trc_big",
        correlation_id="EXT-BIG",
        raw_body=raw_body,
        response_preview={"status": "ACCEPTED"},
        now_utc=_T0,
    )

    assert saved_id is not None
    assert len(repo.saved) == 1
    ev = repo.saved[0]
    assert ev.request_payload_json is None
    assert ev.bronze_uri is not None
    blob_res = await storage.get_bytes(ev.bronze_uri)
    assert blob_res.is_ok
    assert len(blob_res.unwrap()) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES


@pytest.mark.unit
@pytest.mark.asyncio
async def test_record_command_intake_audit_returns_none_without_repo() -> None:
    saved_id = await record_command_intake_audit(
        raw_event_repo=None,
        object_storage=None,
        stream_name="bulk_cmd_intake",
        batch_id="ig_bat_none",
        source_system="mdm_app",
        event_type="bulk.command.request",
        trace_id="ig_trc_none",
        correlation_id="EXT-NONE",
        raw_body={"batchId": "EXT-NONE"},
        response_preview={"status": "ACCEPTED"},
        now_utc=_T0,
    )
    assert saved_id is None
