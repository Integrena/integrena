"""PostgreSQL 16 SQLAlchemy 2.0 adapter for WorkflowLinkRepositoryPort."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from correlation._links_batch import (
    bind_children_by_correlation_keys_in_session,
    record_late_response_links_batch_in_session,
    record_replay_links_batch_in_session,
    register_links_in_session,
)
from correlation._links_mapping import (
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
    cancel_waiting_links_by_parent_in_session,
    claim_expired_links_in_session,
    insert_derived_child_link_in_session,
    mark_link_terminal_in_session,
    reconcile_terminal_children_in_session,
)
from correlation.links_domain import (
    TERMINAL_WORKFLOW_LINK_STATUSES,
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkKind,
    WorkflowLinkStatus,
    WorkflowRunLinkTree,
)
from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
from database.base import utc_now
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, ValidationError

_PG_HINT = "Retry after verifying PostgreSQL connectivity."


def _db_error(code: WorkflowLinkErrorCode, action: str, exc: SQLAlchemyError) -> TransientError:
    return TransientError(
        code=code.value,
        message=f"Failed to {action}: {scrub_string_value(str(exc))}",
        remediation_hint=_PG_HINT,
    )


class SqlAlchemyWorkflowLinkRepository(WorkflowLinkRepositoryPort):
    """Session-scoped PostgreSQL 16 repository for ``platform_workflow_links``."""

    def __init__(self, session: AsyncSession, *, clock: Callable[[], datetime] = utc_now) -> None:
        self._session = session
        self._clock = clock

    def _now(self, ts: datetime | None = None) -> datetime:
        return (ts or self._clock()).astimezone(UTC)

    async def _run_db[T](
        self, code: WorkflowLinkErrorCode, action: str, fn: Callable[[], Awaitable[T]]
    ) -> Result[T, DomainError]:
        try:
            return Result.ok(await fn())
        except SQLAlchemyError as exc:
            return Result.fail(_db_error(code, action, exc))

    async def register_links(self, links: Sequence[WorkflowLink]) -> Result[int, DomainError]:
        if not links:
            return Result.ok(0)
        return await self._run_db(
            WorkflowLinkErrorCode.WRITE_FAILED,
            "register links",
            lambda: register_links_in_session(self._session, links),
        )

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
        clean_mod, clean_key, clean_child = (
            module_name.strip().lower(),
            correlation_key.strip(),
            child_workflow_id.strip(),
        )
        if not clean_mod or not clean_key or not clean_child:
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.INVALID_BIND_ARGS.value,
                    message="module_name, correlation_key, and child_workflow_id are required.",
                    remediation_hint="Supply non-blank correlation and workflow identifiers.",
                )
            )
        if (connection_id is not None and not connection_id.strip()) or (
            vendor is not None and not vendor.strip()
        ):
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.INVALID_BIND_ARGS.value,
                    message="connection_id and vendor must not be blank when provided.",
                    remediation_hint="Omit optional scope filters or supply non-blank values.",
                )
            )
        clean_conn = connection_id.strip() if connection_id is not None else None
        clean_vendor = vendor.strip().lower() if vendor is not None else None
        return await self._run_db(
            WorkflowLinkErrorCode.BIND_FAILED,
            "bind workflow link",
            lambda: bind_child_link_in_session(
                self._session,
                module_name=clean_mod,
                correlation_key=clean_key,
                child_workflow_id=clean_child,
                child_workflow_type=child_workflow_type,
                child_trace_id=child_trace_id,
                connection_id=clean_conn,
                vendor=clean_vendor,
                now_utc=self._now(now_utc),
            ),
        )

    async def bind_children_by_correlation_keys(
        self,
        *,
        module_name: str,
        requests: Sequence[WorkflowLinkBatchBindRequest],
        now_utc: datetime | None = None,
    ) -> Result[tuple[WorkflowLinkBindOutcome, ...], DomainError]:
        clean_mod = module_name.strip().lower()
        if not clean_mod:
            return Result.fail(
                ValidationError(
                    code=WorkflowLinkErrorCode.INVALID_BIND_ARGS.value,
                    message="module_name is required for batch link binding.",
                )
            )
        if not requests:
            return Result.ok(())
        return await self._run_db(
            WorkflowLinkErrorCode.BIND_FAILED,
            "batch bind workflow links",
            lambda: bind_children_by_correlation_keys_in_session(
                self._session, module_name=clean_mod, requests=requests, now_utc=self._now(now_utc)
            ),
        )

    async def record_late_response_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        return await self._run_db(
            WorkflowLinkErrorCode.LATE_RECORD_FAILED,
            "record late link",
            lambda: insert_derived_child_link_in_session(
                self._session,
                parent_link=parent_link,
                child_workflow_id=child_workflow_id,
                child_workflow_type=child_workflow_type,
                link_kind=WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED,
                status=WorkflowLinkStatus.LATE_SUPPRESSED,
                child_trace_id=child_trace_id,
                now_utc=self._now(now_utc),
            ),
        )

    async def record_late_response_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if not entries:
            return Result.ok(0)
        return await self._run_db(
            WorkflowLinkErrorCode.LATE_RECORD_FAILED,
            "batch late links",
            lambda: record_late_response_links_batch_in_session(
                self._session, entries=entries, now_utc=self._now(now_utc)
            ),
        )

    async def record_replay_link(
        self,
        *,
        parent_link: WorkflowLink,
        child_workflow_id: str,
        child_workflow_type: str,
        child_trace_id: str | None = None,
        status: WorkflowLinkStatus = WorkflowLinkStatus.COMPLETED,
        now_utc: datetime | None = None,
    ) -> Result[WorkflowLink, DomainError]:
        return await self._run_db(
            WorkflowLinkErrorCode.WRITE_FAILED,
            "record replay link",
            lambda: insert_derived_child_link_in_session(
                self._session,
                parent_link=parent_link,
                child_workflow_id=child_workflow_id,
                child_workflow_type=child_workflow_type,
                link_kind=WorkflowLinkKind.REPLAY,
                status=status,
                child_trace_id=child_trace_id,
                now_utc=self._now(now_utc),
            ),
        )

    async def record_replay_links_batch(
        self,
        *,
        entries: Sequence[tuple[WorkflowLink, str, str, str | None, WorkflowLinkStatus]],
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if not entries:
            return Result.ok(0)
        return await self._run_db(
            WorkflowLinkErrorCode.WRITE_FAILED,
            "batch replay links",
            lambda: record_replay_links_batch_in_session(
                self._session, entries=entries, now_utc=self._now(now_utc)
            ),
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
                    remediation_hint="Use COMPLETED, FAILED, EXPIRED, CANCELLED, or LATE_SUPPRESSED.",
                )
            )
        clean_child = child_workflow_id.strip()
        if not clean_child:
            return Result.ok(0)
        return await self._run_db(
            WorkflowLinkErrorCode.TERMINAL_UPDATE_FAILED,
            "update link status",
            lambda: mark_link_terminal_in_session(
                self._session,
                child_workflow_id=clean_child,
                status=status,
                now_utc=self._now(completed_at_utc),
            ),
        )

    async def cancel_waiting_links_by_parent(
        self,
        *,
        parent_workflow_id: str,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        clean_parent = parent_workflow_id.strip()
        if not clean_parent:
            return Result.ok(0)
        return await self._run_db(
            WorkflowLinkErrorCode.TERMINAL_UPDATE_FAILED,
            "cancel waiting links",
            lambda: cancel_waiting_links_by_parent_in_session(
                self._session,
                parent_workflow_id=clean_parent,
                now_utc=self._now(now_utc),
            ),
        )

    async def reconcile_terminal_children(
        self,
        *,
        child_statuses: Mapping[str, tuple[WorkflowLinkStatus, datetime | None]],
        child_workflow_types: Mapping[str, str] | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if not child_statuses:
            return Result.ok(0)
        return await self._run_db(
            WorkflowLinkErrorCode.RECONCILE_FAILED,
            "reconcile terminal links",
            lambda: reconcile_terminal_children_in_session(
                self._session,
                child_statuses=child_statuses,
                child_workflow_types=child_workflow_types,
                now_utc=self._now(now_utc),
            ),
        )

    async def claim_expired_waiting_links(
        self, *, module_name: str, now_utc: datetime | None = None, limit: int = 250
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        clean_mod = module_name.strip().lower()
        if not clean_mod or limit <= 0:
            return Result.ok(())
        return await self._run_db(
            WorkflowLinkErrorCode.EXPIRY_CLAIM_FAILED,
            "claim expired links",
            lambda: claim_expired_links_in_session(
                self._session, module_name=clean_mod, now_utc=self._now(now_utc), limit=limit
            ),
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

    async def count_waiting_by_parent_workflow_type(self) -> Result[Mapping[str, int], DomainError]:
        return await self._run_db(
            WorkflowLinkErrorCode.COUNTS_READ_FAILED,
            "count waiting links",
            lambda: count_waiting_links_by_parent_type(self._session),
        )

    async def search_by_correlation(
        self, *, query: str, limit: int = 25
    ) -> Result[tuple[WorkflowLink, ...], DomainError]:
        return await self._run_db(
            WorkflowLinkErrorCode.SEARCH_FAILED,
            "search workflow links",
            lambda: search_links_by_correlation(self._session, query=query, limit=limit),
        )


__all__ = [
    "SqlAlchemyWorkflowLinkRepository",
    "workflow_link_to_domain",
    "workflow_link_to_record",
]
