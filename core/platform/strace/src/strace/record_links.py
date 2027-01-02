"""Best-effort TraceRecordLink upsert helper (zero SQLAlchemy imports)."""

from __future__ import annotations

from collections.abc import Sequence

import structlog

from strace.domain.record_link import TraceRecordLink
from strace.ports import TraceRecordLinkRepositoryPort

logger = structlog.get_logger(__name__)


async def upsert_trace_record_links_best_effort(
    repo: TraceRecordLinkRepositoryPort | None,
    links: Sequence[TraceRecordLink],
    *,
    log_event: str = "trace_record_links_upsert_failed",
    context: dict[str, object] | None = None,
) -> int:
    """Persist TraceRecordLink entries if repo is wired; log structured error without raising."""
    if repo is None or not links:
        return 0
    res = await repo.bulk_upsert(tuple(links))
    if res.is_err:
        err = res.unwrap_err()
        extra = dict(context or {})
        logger.error(log_event, link_count=len(links), error_code=err.code, **extra)
        return 0
    return res.unwrap()


__all__ = ["upsert_trace_record_links_best_effort"]
