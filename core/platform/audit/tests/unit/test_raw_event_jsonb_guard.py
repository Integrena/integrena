"""SRP unit tests verifying fast-fail inline JSONB cap on RawEventAudit persistence."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from audit.adapters import SqlAlchemyRawEventAuditRepository
from audit.domain import RawEventAudit
from database import INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE, MAX_INLINE_JSONB_BYTES


class _UnusedSession(AsyncSession):
    def __init__(self) -> None:
        pass


@pytest.mark.unit
@pytest.mark.asyncio
async def test_raw_event_repository_rejects_oversized_inline_jsonb() -> None:
    repo = SqlAlchemyRawEventAuditRepository(_UnusedSession())
    oversized = RawEventAudit.received(
        source_system="webhook_source",
        event_type="device.batch",
        payload_sha256=hashlib.sha256(b"oversized").hexdigest(),
        payload_bytes=MAX_INLINE_JSONB_BYTES + 128,
        request_payload_json={"blob": "x" * MAX_INLINE_JSONB_BYTES},
        received_at_utc=datetime(2026, 12, 24, 12, 0, tzinfo=UTC),
    ).unwrap()

    res = await repo.save(oversized)
    assert res.is_err
    assert res.unwrap_err().code == INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE
