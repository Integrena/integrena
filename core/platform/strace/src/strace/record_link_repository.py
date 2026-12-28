"""SQLAlchemy repositories for idempotent run-to-record lineage links."""

from __future__ import annotations

from collections.abc import Sequence

import structlog
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result, TransientError
from strace.domain.record_link import TraceRecordLink
from strace.models import TraceRecordLinkRecord
from strace.ports import TraceRecordLinkRepositoryPort

logger = structlog.get_logger(__name__)


def trace_record_link_to_domain(record: TraceRecordLinkRecord) -> TraceRecordLink:
    """Explicit dot-notation mapper from TraceRecordLinkRecord to TraceRecordLink."""
    return TraceRecordLink(
        id=record.id,
        trace_id=record.trace_id,
        entity_key=record.entity_key,
        record_id=record.record_id,
        display_key=record.display_key,
        secondary_key=record.secondary_key,
        summary=record.summary,
        status=record.status,
        delivery_status=record.delivery_status,
        created_at_utc=record.created_at_utc,
    )


def _deduplicate_links(links: Sequence[TraceRecordLink]) -> list[TraceRecordLink]:
    deduped: dict[tuple[str, str, str], TraceRecordLink] = {}
    for link in links:
        deduped[(link.trace_id, link.entity_key, link.record_id)] = link
    return list(deduped.values())


class SqlAlchemyTraceRecordLinkRepository(TraceRecordLinkRepositoryPort):
    """Session-scoped PostgreSQL repository for trace_record_links."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        unique_links = _deduplicate_links(links)
        if not unique_links:
            return Result.ok(0)
        rows = [
            {
                "id": link.id,
                "trace_id": link.trace_id,
                "entity_key": link.entity_key,
                "record_id": link.record_id,
                "display_key": link.display_key,
                "secondary_key": link.secondary_key,
                "summary": link.summary,
                "status": link.status,
                "delivery_status": link.delivery_status,
                "created_at_utc": link.created_at_utc,
            }
            for link in unique_links
        ]
        try:
            stmt = pg_insert(TraceRecordLinkRecord).values(rows)
            upsert_stmt = stmt.on_conflict_do_update(
                constraint="uq_trace_record_links_trace_entity_record",
                set_={
                    "display_key": stmt.excluded.display_key,
                    "secondary_key": stmt.excluded.secondary_key,
                    "summary": stmt.excluded.summary,
                    "status": stmt.excluded.status,
                    "delivery_status": stmt.excluded.delivery_status,
                },
            )
            await self._session.execute(upsert_stmt)
            await self._session.flush()
            return Result.ok(len(rows))
        except SQLAlchemyError as exc:
            logger.exception("trace_record_links_bulk_upsert_failed", row_count=len(rows))
            return Result.fail(
                TransientError(
                    code="TRACE_RECORD_LINKS_STORE_ERROR",
                    message=f"Failed to persist trace record links: {exc}",
                    remediation_hint="Verify PostgreSQL availability and trace_record_links schema.",
                )
            )

    async def list_by_trace_id(
        self,
        trace_id: str,
        *,
        limit: int = 200,
        offset: int = 0,
    ) -> list[TraceRecordLink]:
        clean = trace_id.strip()
        if not clean:
            return []
        safe_limit = max(1, min(limit, 500))
        safe_offset = max(0, offset)
        stmt = (
            select(TraceRecordLinkRecord)
            .where(TraceRecordLinkRecord.trace_id == clean)
            .order_by(TraceRecordLinkRecord.created_at_utc.desc(), TraceRecordLinkRecord.id.desc())
            .limit(safe_limit)
            .offset(safe_offset)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [trace_record_link_to_domain(row) for row in rows]

    async def count_by_trace_id(self, trace_id: str) -> int:
        clean = trace_id.strip()
        if not clean:
            return 0
        stmt = (
            select(func.count())
            .select_from(TraceRecordLinkRecord)
            .where(TraceRecordLinkRecord.trace_id == clean)
        )
        count = (await self._session.execute(stmt)).scalar_one()
        return int(count or 0)

    async def list_by_record(
        self,
        entity_key: str,
        record_id: str,
        *,
        limit: int = 20,
    ) -> list[TraceRecordLink]:
        clean_entity = entity_key.strip()
        clean_record = record_id.strip()
        if not clean_entity or not clean_record:
            return []
        safe_limit = max(1, min(limit, 100))
        stmt = (
            select(TraceRecordLinkRecord)
            .where(
                TraceRecordLinkRecord.entity_key == clean_entity,
                TraceRecordLinkRecord.record_id == clean_record,
            )
            .order_by(TraceRecordLinkRecord.created_at_utc.desc(), TraceRecordLinkRecord.id.desc())
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [trace_record_link_to_domain(row) for row in rows]


class DatabaseProviderTraceRecordLinkRepository(TraceRecordLinkRepositoryPort):
    """Session-per-operation repository backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def bulk_upsert(self, links: Sequence[TraceRecordLink]) -> Result[int, DomainError]:
        if not links:
            return Result.ok(0)
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyTraceRecordLinkRepository(s).bulk_upsert(links),
        )

    async def list_by_trace_id(
        self,
        trace_id: str,
        *,
        limit: int = 200,
        offset: int = 0,
    ) -> list[TraceRecordLink]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyTraceRecordLinkRepository(s).list_by_trace_id(
                trace_id, limit=limit, offset=offset
            ),
        )

    async def count_by_trace_id(self, trace_id: str) -> int:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyTraceRecordLinkRepository(s).count_by_trace_id(trace_id),
        )

    async def list_by_record(
        self,
        entity_key: str,
        record_id: str,
        *,
        limit: int = 20,
    ) -> list[TraceRecordLink]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyTraceRecordLinkRepository(s).list_by_record(
                entity_key, record_id, limit=limit
            ),
        )


__all__ = [
    "DatabaseProviderTraceRecordLinkRepository",
    "SqlAlchemyTraceRecordLinkRepository",
    "trace_record_link_to_domain",
]
