"""Unit tests for best-effort TraceRecordLink upsert helper."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from seedwork import DomainError, Result, TransientError
from strace import TraceRecordLink, upsert_trace_record_links_best_effort

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _InMemoryTraceLinkRepo:
    def __init__(self, *, fail: bool = False) -> None:
        self.links: list[TraceRecordLink] = []
        self._fail = fail

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        if self._fail:
            return Result.fail(TransientError(code="DB_BUSY", message="pool full"))
        self.links.extend(links)
        return Result.ok(len(links))

    async def list_by_trace_id(
        self, trace_id: str, *, limit: int = 200, offset: int = 0
    ) -> list[TraceRecordLink]:
        return [lnk for lnk in self.links if lnk.trace_id == trace_id][offset : offset + limit]

    async def count_by_trace_id(self, trace_id: str) -> int:
        return sum(1 for lnk in self.links if lnk.trace_id == trace_id)

    async def list_by_record(
        self, entity_key: str, record_id: str, *, limit: int = 20
    ) -> list[TraceRecordLink]:
        return [
            lnk for lnk in self.links if lnk.entity_key == entity_key and lnk.record_id == record_id
        ][:limit]


@pytest.mark.unit
async def test_upsert_trace_record_links_best_effort_persists_or_swallows_errors() -> None:
    link = TraceRecordLink.create(
        trace_id="ig_trc_1",
        entity_key="interval_readings",
        record_id="rec_1",
        display_key="vendor:ep",
        created_at_utc=_T0,
    )
    assert await upsert_trace_record_links_best_effort(None, (link,)) == 0

    ok_repo = _InMemoryTraceLinkRepo()
    assert await upsert_trace_record_links_best_effort(ok_repo, (link,)) == 1
    assert len(ok_repo.links) == 1

    fail_repo = _InMemoryTraceLinkRepo(fail=True)
    assert await upsert_trace_record_links_best_effort(fail_repo, (link,)) == 0
