"""PostgreSQL 16 SQLAlchemy 2.0 adapter for WorkflowLinkRepositoryPort."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from correlation._links_mapping import (
    workflow_link_row_dict,
    workflow_link_to_domain,
    workflow_link_to_record,
)
from correlation._links_queries import (
    count_waiting_links_by_parent_type,
    fetch_run_tree,
    search_links_by_correlation,
)
from correlation._links_writes import (
    bind_child_link_in_session,
    claim_expired_links_in_session,
    reconcile_terminal_children_in_session,
)
from correlation.links_domain import (
    TERMINAL_WORKFLOW_LINK_STATUSES,
    WorkflowLink,
    WorkflowLinkBindOutcome,
    WorkflowLinkKind,
    WorkflowLinkStatus,
    WorkflowRunLinkTree,
)
from correlation.links_models import WorkflowLinkRecord
from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
from database.base import utc_now
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, ValidationError

_INSERT_CHUNK_SIZE = 1000
_PG_HINT = "Retry after verifying PostgreSQL connectivity."


def _db_error(code: WorkflowLinkErrorCode, action: str, exc: SQLAlchemyError) -> TransientError:
    return TransientError(
        code=code.value,
        message=f"Failed to {action}: {scrub_string_value(str(exc))}",
        remediation_hint=_PG_HINT,
    )


class SqlAlchemyWorkflowLinkRepository(WorkflowLinkRepositoryPort):
    """Session-scoped PostgreSQL 16 repository for ``platform_workflow_links``."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session = session
        self._clock = clock

    async def register_links(self, links: Sequence[WorkflowLink]) -> Result[int, DomainError]:
        if not links:
            return Result.ok(0)
        inserted = 0
        try:
            for idx in range(0, len(links), _INSERT_CHUNK_SIZE):
                chunk = links[idx : idx + _INSERT_CHUNK_SIZE]
                stmt = (
                    pg_insert(WorkflowLinkRecord)
                    .values([workflow_link_row_dict(item) for item in chunk])
                    .on_conflict_do_nothing()
                    .returning(WorkflowLinkRecord.id)
                )
                inserted += len((await self._session.execute(stmt)).scalars().all())
            return Result.ok(inserted)
        except SQLAlchemyError as exc:
            return Result.fail(_db_error(WorkflowLinkErrorCode.WRITE_FAILED, "register links", exc))

    async def bind_child_by_correlation_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        child_workflow_id: str,
        child_workflow_type: str | None = None,
        child_trace_id: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLinkBindOutcome, DomainError]:
        clean_mod = module_name.strip().lower()
        clean_key = correlation_key.strip()
        clean_child = child_workflow_id.strip()
        if not clean_mod or not clean_key or not clean_child:
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.INVALID_BIND_ARGS.value,
                    message="module_name, correlation_key, and child_workflow_id are required.",
                    remediation_hint="Supply non-blank correlation and workflow identifiers.",
                )
            )
        if connection_id is not None and not connection_id.strip():
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.INVALID_BIND_ARGS.value,
                    message="connection_id must not be blank when provided.",
                    remediation_hint="Omit connection_id or pass a valid connection identifier.",
                )
            )
        if vendor is not None and not vendor.strip():
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.INVALID_BIND_ARGS.value,
                    message="vendor must not be blank when provided.",
                    remediation_hint="Omit vendor or pass a valid vendor slug.",
                )
            )
        now = (now_utc or self._clock()).astimezone(UTC)
        clean_conn = connection_id.strip() if connection_id is not None else None
        clean_vendor = vendor.strip().lower() if vendor is not None else None
        try:
            outcome = await bind_child_link_in_session(
                self._session,
                module_name=clean_mod,
                correlation_key=clean_key,
                child_workflow_id=clean_child,
                child_workflow_type=child_workflow_type,
                child_trace_id=child_trace_id,
                connection_id=clean_conn,
                vendor=clean_vendor,
                now_utc=now,
            )
            return Result.ok(outcome)
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.BIND_FAILED, "bind workflow link", exc)
            )

    async def record_late_callback_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        now = (now_utc or self._clock()).astimezone(UTC)
        late = WorkflowLink.create(
            module_name=parent_link.module_name,
            root_workflow_id=parent_link.root_workflow_id,
            parent_workflow_id=parent_link.parent_workflow_id,
            parent_workflow_type=parent_link.parent_workflow_type,
            child_workflow_id=child_workflow_id,
            child_workflow_type=child_workflow_type,
            link_kind=WorkflowLinkKind.LATE_CALLBACK_SUPPRESSED,
            status=WorkflowLinkStatus.LATE_SUPPRESSED,
            correlation_key=parent_link.correlation_key,
            secondary_key=parent_link.secondary_key,
            item_label=parent_link.item_label,
            waiting_on_label=parent_link.waiting_on_label,
            root_trace_id=parent_link.root_trace_id,
            child_trace_id=child_trace_id,
            connection_id=parent_link.connection_id,
            vendor=parent_link.vendor,
            expires_at_utc=parent_link.expires_at_utc,
            clock=lambda: now,
        )
        try:
            self._session.add(workflow_link_to_record(late))
            await self._session.flush()
            return Result.ok(late)
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(
                    WorkflowLinkErrorCode.LATE_RECORD_FAILED, "record late callback link", exc
                )
            )

    async def mark_link_terminal(
        self,
        *,
        child_workflow_id: str,
        status: WorkflowLinkStatus,
        completed_at_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if status not in TERMINAL_WORKFLOW_LINK_STATUSES:
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.NON_TERMINAL_STATUS.value,
                    message=f"Status '{status.value}' is not a terminal workflow link status.",
                    remediation_hint="Use COMPLETED, FAILED, EXPIRED, or LATE_SUPPRESSED.",
                )
            )
        clean_child = child_workflow_id.strip()
        if not clean_child:
            return Result.ok(0)
        now = (completed_at_utc or self._clock()).astimezone(UTC)
        try:
            stmt = (
                update(WorkflowLinkRecord)
                .where(
                    WorkflowLinkRecord.child_workflow_id == clean_child,
                    WorkflowLinkRecord.status.in_(
                        (WorkflowLinkStatus.WAITING.value, WorkflowLinkStatus.RUNNING.value)
                    ),
                )
                .values(status=status.value, completed_at_utc=now, updated_at_utc=now)
                .returning(WorkflowLinkRecord.id)
            )
            return Result.ok(len((await self._session.execute(stmt)).scalars().all()))
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.TERMINAL_UPDATE_FAILED, "update link status", exc)
            )

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if not child_statuses:
            return Result.ok(0)
        now = (now_utc or self._clock()).astimezone(UTC)
        try:
            updated = await reconcile_terminal_children_in_session(
                self._session, child_statuses=child_statuses, now_utc=now
            )
            return Result.ok(updated)
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.RECONCILE_FAILED, "reconcile terminal links", exc)
            )

    async def claim_expired_waiting_links(
        self,
        *,
        module_name: str,
        now_utc: datetime | None = None,
        limit: int = 250,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        clean_mod = module_name.strip().lower()
        if not clean_mod or limit <= 0:
            return Result.ok(())
        now = (now_utc or self._clock()).astimezone(UTC)
        try:
            claimed = await claim_expired_links_in_session(
                self._session, module_name=clean_mod, now_utc=now, limit=limit
            )
            return Result.ok(claimed)
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.EXPIRY_CLAIM_FAILED, "claim expired links", exc)
            )

    async def get_run_tree(
        self,
        *,
        workflow_id: str,
        status_filter: WorkflowLinkStatus | None = None,
        limit: int = 20,
        cursor: str | None = None,
    ) -> Result[WorkflowRunLinkTree, DomainError]:
        try:
            return await fetch_run_tree(
                self._session,
                workflow_id=workflow_id,
                status_filter=status_filter,
                limit=limit,
                cursor=cursor,
            )
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.TREE_READ_FAILED, "load workflow link tree", exc)
            )

    async def count_waiting_by_parent_workflow_type(
        self,
    ) -> Result[Mapping[str, int], DomainError]:
        try:
            return Result.ok(await count_waiting_links_by_parent_type(self._session))
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.COUNTS_READ_FAILED, "count waiting links", exc)
            )

    async def search_by_correlation(
        self,
        *,
        query: str,
        limit: int = 25,
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        try:
            return Result.ok(
                await search_links_by_correlation(self._session, query=query, limit=limit)
            )
        except SQLAlchemyError as exc:
            return Result.fail(
                _db_error(WorkflowLinkErrorCode.SEARCH_FAILED, "search workflow links", exc)
            )


__all__ = [
    "SqlAlchemyWorkflowLinkRepository",
    "workflow_link_to_domain",
    "workflow_link_to_record",
]
